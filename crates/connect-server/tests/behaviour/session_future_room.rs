//! Two owned SDK clients and one signed Session on the real loopback listener.
use super::*;

pub(super) fn one<T>(first: T) -> NonEmpty<T> {
    NonEmpty {
        first,
        rest: Vec::new(),
    }
}

pub(super) async fn open(f: &Fixture) -> (Client, sdk::Session, Client, sdk::Session) {
    let capabilities = vec!["audio".into(), "video".into()];
    identities::ready_endpoint_with_capabilities(f, capabilities.clone()).await;
    let mut grants = Scope::collaboration(vec!["*".into()]);
    grants
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    let config = identities::party_with_scope(f, &f.peer.identity_id, 196, capabilities, grants);
    let tenant: sdk::TenantId = "tnt_default".parse().unwrap();
    let publisher = Client::connect(f.client.clone(), tenant.clone())
        .await
        .unwrap();
    let subscriber = Client::connect(config, tenant).await.unwrap();
    let room = publisher
        .create_conversation(
            vec![f.peer.identity_id.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("future-room"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let guest = room
        .refresh(options())
        .await
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id.as_str() == f.peer.identity_id)
        .unwrap()
        .id;
    let caps = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let sending = room
        .invite(
            "future-session".parse().unwrap(),
            vec![guest],
            sdk::SessionMedium::VoiceVideo,
            "conference".into(),
            caps.clone(),
            mutation("future-invite"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let receiving = subscriber
        .conversation_by_id(room.id().clone())
        .session_by_id(sending.id().clone());
    receiving
        .accept(
            caps,
            sdk::TopologyRevision::try_from(0).unwrap(),
            mutation("future-accept"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    (publisher, sending, subscriber, receiving)
}

pub(super) async fn offer(
    session: &sdk::Session,
    id: &str,
    streams: NonEmpty<sdk::OfferedStream>,
) -> sdk::Connection {
    let operation = session
        .offer_connection(
            id.parse().unwrap(),
            streams,
            mutation(&format!("{id}-offer")),
        )
        .await
        .unwrap_or_else(|e| panic!("{id} submission failed {e:?}"));
    let current = operation
        .wait(options())
        .await
        .unwrap_or_else(|e| panic!("{id} receipt failed {e:?}"));
    assert_eq!(current.snapshot.state, sdk::OperationState::Completed);
    assert_eq!(current.value.id().as_str(), id);
    assert!(current.value.native_negotiation().unwrap().is_some());
    current.value
}
