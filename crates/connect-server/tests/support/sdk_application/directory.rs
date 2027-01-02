//! Addresses, peer capabilities, routes, provider deliveries, observations
//! and health through the current SDK handles, against the real server.
use super::*;
use connect_client::sdk::{BrowserBindingScope, RouteParticipant};
use connect_protocol::{
    events::ObservationQuery,
    provisioning::EndpointTransport,
    routing::{FailoverPolicy, RouteDirection, RouteMedium, RoutePurpose},
};

fn route(media: Vec<RouteMedium>) -> RouteParticipant {
    RouteParticipant {
        purpose: RoutePurpose::Session,
        direction: RouteDirection::Outgoing,
        media,
        transports: vec![EndpointTransport::Quic],
        preferred_device_id: None,
        failover: FailoverPolicy::None,
        reachability: None,
    }
}
fn binding(room: &sdk::Conversation) -> BrowserBindingScope {
    BrowserBindingScope {
        conversation_id: Some(room.id().clone()),
        session_id: None,
    }
}
fn observed() -> ObservationQuery {
    ObservationQuery {
        after: None,
        limit: Some(10),
        wait_ms: 0,
    }
}

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let operator = f.client("operator").await;
    let room = f.room(&reviews, "directory-room").await;
    let outside = operator.conversation_by_id(room.id().clone());
    let snapshot = room.refresh(wait()).await.unwrap();
    let peer = f.identity("agent");
    let peer_participant = snapshot
        .participants
        .iter()
        .find(|p| p.identity_id == peer)
        .unwrap()
        .id
        .clone();

    // directory.health
    let health = reviews.health(wait()).await.unwrap();
    assert_eq!(
        health.installation_id,
        f.server.store.installation_id().unwrap()
    );
    assert_eq!(health.schema, connect_store::SCHEMA_VERSION);
    assert_eq!(health.profile, connect_protocol::PROFILE);
    assert!(health.readiness.is_some());

    // directory.resolve
    let identity = reviews
        .resolve("connect:agent@local", wait())
        .await
        .unwrap();
    assert_eq!(
        (identity.id.as_str(), identity.alias.as_str()),
        (peer.as_str(), "agent")
    );
    refused(
        reviews.resolve("connect:nobody@local", wait()).await,
        FORBIDDEN_READ,
    );
    refused(
        reviews.resolve("not an address", wait()).await,
        INVALID_READ,
    );

    // directory.capabilities
    let able = reviews
        .capabilities_of("connect:agent@local", Some(room.id().clone()), wait())
        .await
        .unwrap();
    assert_eq!(
        (
            able.identity_id.as_str(),
            able.conversation_id.as_deref(),
            able.participant_id.as_deref()
        ),
        (
            peer.as_str(),
            Some(room.id().as_str()),
            Some(peer_participant.as_str())
        )
    );
    refused(
        operator
            .capabilities_of("connect:agent@local", Some(room.id().clone()), wait())
            .await,
        FORBIDDEN_READ,
    );
    refused(
        reviews
            .capabilities_of("not an address", None, wait())
            .await,
        INVALID_READ,
    );

    // conversation.provider-status
    let status = room.provider_status(wait()).await.unwrap();
    assert!(status.deliveries.is_empty());
    refused(outside.provider_status(wait()).await, FORBIDDEN_READ);
    refused(
        nowhere(&reviews).provider_status(wait()).await,
        FORBIDDEN_READ,
    );

    // participant.route
    let found = room
        .participant_by_id(peer_participant.clone())
        .route(route(vec![RouteMedium::Audio]), wait())
        .await
        .unwrap();
    assert_eq!(
        (
            found.conversation_id.as_str(),
            found.participant_id.as_str()
        ),
        (room.id().as_str(), peer_participant.as_str())
    );
    assert!(found.selected.is_none());
    assert!(found
        .candidates
        .iter()
        .all(|c| c.transport == EndpointTransport::Quic));
    assert_eq!(found.candidates.len(), 1);
    refused(
        outside
            .participant_by_id(peer_participant.clone())
            .route(route(vec![RouteMedium::Audio]), wait())
            .await,
        FORBIDDEN_READ,
    );
    refused(
        room.participant_by_id(peer_participant.clone())
            .route(route(vec![]), wait())
            .await,
        INVALID_READ,
    );

    // directory.browser-binding
    // This server has no browser media, and says so to everybody: the
    // function carries the server's answer, whoever asks.
    refused(
        reviews.browser_binding(binding(&room), wait()).await,
        UNSUPPORTED_READ,
    );
    refused(
        operator.browser_binding(binding(&room), wait()).await,
        UNSUPPORTED_READ,
    );
    refused(
        reviews
            .browser_binding(binding(&nowhere(&reviews)), wait())
            .await,
        UNSUPPORTED_READ,
    );

    // session.observations
    let store = &f.server.store;
    let me = store
        .authenticate(&f.control("reviews").credential)
        .unwrap();
    let session = store.execute(
        &me.credential_id,
        &connect_protocol::Operation::SessionInvite {
            request_id: "directory-invite".into(),
            conversation_id: room.id().as_str().into(),
            participant_id: peer.as_str().into(),
            media: vec!["audio".into()],
        },
    );
    let Ok(connect_protocol::Outcome::Session(session)) = session else {
        panic!("expected a session")
    };
    let session_id: sdk::SessionId = session.id.parse().unwrap();
    let seen = room
        .session_by_id(session_id.clone())
        .observations(observed(), wait())
        .await
        .unwrap();
    assert_eq!(
        (seen.conversation_id.as_str(), seen.session_id.as_str()),
        (room.id().as_str(), session_id.as_str())
    );
    assert!(seen.observations.is_empty() && !seen.cursor.is_empty());
    refused(
        outside
            .session_by_id(session_id.clone())
            .observations(observed(), wait())
            .await,
        FORBIDDEN_READ,
    );
    refused(
        room.session_by_id("sess_nobody_started".parse().unwrap())
            .observations(observed(), wait())
            .await,
        FORBIDDEN_READ,
    );

    let bare = f.client_without_application("reviews").await;
    unsent(bare.health(wait()).await, ErrorKind::Unsupported, false);
    unsent(
        bare.resolve("connect:agent@local", wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    for client in [bare, operator, reviews] {
        client.close(wait()).await.unwrap();
    }
}
