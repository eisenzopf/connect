//! The four contact functions of `sdk::Client` against the real server.
use super::*;
use connect_protocol::contacts::OwnershipState;

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let agent = f.client("agent").await;
    let operator = f.client("operator").await;
    // Sharing a Conversation is what lets two people pair.
    let _room = f.room(&reviews, "contacts-room").await;
    let (me, peer, stranger) = (
        f.identity("reviews"),
        f.identity("agent"),
        f.identity("operator"),
    );
    let until = now() + 300;

    // contact.pairing.start
    let pending = reviews
        .start_contact_pairing(peer.clone(), until, change("pair-start"))
        .await
        .unwrap();
    assert_eq!(
        (
            pending.owner_identity_id.as_str(),
            pending.peer_identity_id.as_str(),
            pending.expires_at,
            pending.state.clone()
        ),
        (me.as_str(), peer.as_str(), until, OwnershipState::Pending)
    );
    let challenge = pending.challenge.clone().expect("the one-use challenge");
    assert!(!format!("{pending:?}").contains(&challenge));
    let again = reviews
        .start_contact_pairing(peer.clone(), until, change("pair-start"))
        .await
        .unwrap();
    assert_eq!(
        (again.id.as_str(), again.state),
        (pending.id.as_str(), OwnershipState::Pending)
    );
    refused(
        reviews
            .start_contact_pairing(peer.clone(), until + 1, change("pair-start"))
            .await,
        CONFLICT,
    );
    refused(
        reviews
            .start_contact_pairing(stranger.clone(), until, change("pair-stranger"))
            .await,
        FORBIDDEN,
    );
    refused(
        reviews
            .start_contact_pairing(peer.clone(), 0, change("pair-wrong"))
            .await,
        INVALID,
    );

    // contact.state
    let state = reviews.contact_state(peer.clone(), wait()).await.unwrap();
    assert_eq!(
        (
            state.peer_identity_id.as_str(),
            state.ownership,
            state.pairing_id.as_deref(),
            state.sms_consent
        ),
        (
            peer.as_str(),
            OwnershipState::Pending,
            Some(pending.id.as_str()),
            false
        )
    );
    refused(
        reviews.contact_state(stranger.clone(), wait()).await,
        FORBIDDEN_READ,
    );
    refused(
        reviews
            .contact_state("idn_nobody_at_all".parse().unwrap(), wait())
            .await,
        FORBIDDEN_READ,
    );

    // contact.pairing.complete: only the peer, with the challenge
    refused(
        reviews
            .complete_contact_pairing(&pending.id, &challenge, change("pair-complete-owner"))
            .await,
        FORBIDDEN,
    );
    refused(
        operator
            .complete_contact_pairing(&pending.id, &challenge, change("pair-complete-stranger"))
            .await,
        FORBIDDEN,
    );
    refused(
        agent
            .complete_contact_pairing(
                "pair_nobody_started",
                &challenge,
                change("pair-complete-wrong"),
            )
            .await,
        FORBIDDEN,
    );
    let verified = agent
        .complete_contact_pairing(&pending.id, &challenge, change("pair-complete"))
        .await
        .unwrap();
    assert_eq!(
        (verified.id.as_str(), verified.state.clone()),
        (pending.id.as_str(), OwnershipState::VerifiedNative)
    );
    assert!(verified.challenge.is_none());
    assert_eq!(
        agent
            .complete_contact_pairing(&pending.id, &challenge, change("pair-complete"))
            .await
            .unwrap(),
        verified
    );
    refused(
        agent
            .complete_contact_pairing(&pending.id, "another-challenge", change("pair-complete"))
            .await,
        CONFLICT,
    );
    let state = reviews.contact_state(peer.clone(), wait()).await.unwrap();
    assert_eq!(state.ownership, OwnershipState::VerifiedNative);
    assert!(state.verified_at.is_some());

    // contact.pairing.revoke
    refused(
        operator
            .revoke_contact_pairing(&pending.id, change("pair-revoke-stranger"))
            .await,
        FORBIDDEN,
    );
    refused(
        reviews
            .revoke_contact_pairing("pair_nobody_started", change("pair-revoke-wrong"))
            .await,
        FORBIDDEN,
    );
    let revoked = reviews
        .revoke_contact_pairing(&pending.id, change("pair-revoke"))
        .await
        .unwrap();
    assert_eq!(
        (revoked.id.as_str(), revoked.state.clone()),
        (pending.id.as_str(), OwnershipState::Revoked)
    );
    assert_eq!(
        reviews
            .revoke_contact_pairing(&pending.id, change("pair-revoke"))
            .await
            .unwrap(),
        revoked
    );
    refused(
        reviews
            // The pairing is looked up first: another one under the same id is one nobody has.
            .revoke_contact_pairing("pair_another", change("pair-revoke"))
            .await,
        FORBIDDEN,
    );
    assert_eq!(
        reviews
            .contact_state(peer.clone(), wait())
            .await
            .unwrap()
            .ownership,
        OwnershipState::Revoked
    );

    let bare = f.client_without_application("reviews").await;
    unsent(
        bare.contact_state(peer.clone(), wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare.start_contact_pairing(peer, until, change("bare-pair"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    for client in [bare, operator, agent, reviews] {
        client.close(wait()).await.unwrap();
    }
}
