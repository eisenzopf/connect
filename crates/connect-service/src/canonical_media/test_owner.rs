//! Test authority for one bound Core controller. No network or production grant.
#![allow(clippy::unwrap_used)]
use super::*;
use rvoip_core::{
    identity::{AuthenticationMethod, IdentityAssurance},
    ids::{ConversationId, ParticipantId},
    participant::{ParticipantKind, ParticipantRole},
    relationships::Membership,
    staged_streams::MediaOwner,
    stream_lifecycle::*,
};

pub(crate) fn principal(identity: &str) -> AuthenticatedPrincipal {
    AuthenticatedPrincipal {
        subject: identity.into(),
        tenant: Some("fixture".into()),
        issuer: Some("fixture".into()),
        scopes: vec![],
        expires_at: Some(chrono::Utc::now() + chrono::Duration::minutes(5)),
        method: AuthenticationMethod::Bearer,
        assurance: IdentityAssurance::Anonymous,
    }
}
pub(crate) fn owner(
    identity: &str,
    cid: &ConversationId,
    sid: &SessionId,
    connection: &ConnectionId,
) -> MediaOwner {
    let now = chrono::Utc::now();
    let identity = IdentityBinding::from_authenticated(
        &principal(identity),
        IdentityId::from_string(identity),
        now,
    )
    .unwrap();
    let member = Membership::admit(
        identity.clone(),
        cid.clone(),
        ParticipantId::from_string(connection.as_str()),
        ParticipantKind::Human,
        ParticipantRole::Agent,
    )
    .unwrap();
    let presence = SessionAppearance::admit(&member, sid.clone(), None).unwrap();
    let mut endpoint = EndpointBinding::provision(
        identity.clone(),
        EndpointId::from_string(format!("ep-{}", connection.as_str())),
        DeviceId::from_string(format!("dev-{}", connection.as_str())),
        Transport::Quic,
        "fixture://local".into(),
    )
    .unwrap();
    endpoint
        .verify(&identity, "synthetic-resource-proof".into(), now)
        .unwrap();
    let mut binding =
        ConnectionBinding::prepare(&member, &presence, &endpoint, connection.clone()).unwrap();
    binding
        .observe_ready(&member, &presence, &endpoint, 1)
        .unwrap();
    binding.activate(&member, &presence, &endpoint).unwrap();
    let capability = MediaCapability {
        medium: Medium::Audio,
        formats: vec![MediaFormat::Encoded {
            name: "pcmu".into(),
            clock_rate_hz: 8000,
            channels: 1,
            fmtp: None,
        }],
    };
    let profile = EndpointMediaCapabilities {
        send: vec![capability.clone()],
        receive: vec![capability],
        max_streams: 1,
        renegotiation: true,
    };
    MediaOwner {
        actor: member.clone(),
        member,
        presence,
        endpoint,
        connection: binding,
        may_control: true,
        send_media: [Medium::Audio].into_iter().collect(),
        receive_media: [Medium::Audio].into_iter().collect(),
        local: profile.clone(),
        remote: profile,
        may_route_source: true,
    }
}
