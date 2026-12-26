//! A second native receiver named by the original SIP invitation. Someone who
//! joins later is outside that invitation's audience and may not hear the phone.
use super::*;

// Membership in the conversation is insufficient. The original SIP invitation
// and the later signed receiver offer must each address the other appearance.
pub(super) async fn add(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    revision: u64,
    name: &str,
    kind: IdentityKind,
    config: impl FnOnce(&str) -> CanonicalClientConfig,
) -> Peer {
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: identity,
        ..
    } = f
        .server
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::Identity {
                operation_id: format!("identity-{name}"),
                alias: name.into(),
                kind: kind.clone(),
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("missing receiver identity")
    };
    let added = owner
        .participant_change(
            cid,
            &format!("add-{name}"),
            Some(revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity,"kind":kind,"role":"consultant"}),
            ),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!("missing receiver appearance")
    };
    let config = config(&identity);
    Peer {
        client: CanonicalClient::open(config.clone()).await.unwrap(),
        config: Some(config),
        identity,
        participant: participant.participant_id,
        id: name.into(),
        handle: 0,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    }
}

fn offered(request: &Request) -> Value {
    let Action::Invite { capabilities, .. } = &request.action else {
        panic!("receiver needs the original invitation")
    };
    capabilities.clone()
}

/// The receiver sees exactly the one invitation that dialed the phone.
pub(super) async fn invited(held: &mut Peer, request: &Request, record: &str) {
    use sha2::{Digest, Sha256};
    let invitation = tokio::time::timeout(
        Duration::from_secs(5),
        held.client.receive_session_invitation(),
    )
    .await
    .expect("directed original invitation")
    .unwrap();
    let wire = invitation.original();
    assert_eq!(wire["cid"], request.conversation_id);
    assert_eq!(wire["sid"], request.session_id);
    let digest = Sha256::digest(record.as_bytes());
    assert_eq!(
        wire["operation_id"],
        format!("sinv_{}", hex::encode(&digest[..16]))
    );
    assert_eq!(wire["payload"]["to"], json!([held.participant]));
    assert_eq!(wire["payload"]["capabilities_offer"], offered(request));
}

pub(super) async fn accept(
    f: &Fixture,
    owner: &mut CanonicalClient,
    held: &mut Peer,
    request: &Request,
    replayed: String,
) {
    // Serialize answers so each relay can be checked against the exact
    // signed request that still owns delivery to this physical caller.
    let capabilities = offered(request);
    accept_later(f, held, &request.conversation_id, capabilities.clone()).await;
    tokio::time::timeout(
        Duration::from_secs(5),
        acceptance_relay(
            owner,
            request,
            &held.participant,
            &capabilities,
            vec![replayed],
        ),
    )
    .await
    .expect("receiver acceptance for the replayed original");
}

/// Accept the original invitation once the call already runs.
pub(super) async fn accept_later(f: &Fixture, held: &mut Peer, cid: &str, capabilities: Value) {
    held.client
        .session_command(Request {
            operation_id: format!("accept-{}", held.id),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(f)),
            action: Action::Accept { capabilities },
        })
        .await
        .unwrap();
}
