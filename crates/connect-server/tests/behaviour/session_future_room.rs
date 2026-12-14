//! Two owned SDK clients and one signed Session on the real loopback listener.
use super::*;

pub(super) fn one<T>(first: T) -> NonEmpty<T> {
    NonEmpty {
        first,
        rest: Vec::new(),
    }
}

pub(super) async fn open(f: &Fixture) -> (Client, sdk::Session, Client, sdk::Session) {
    let (publisher, sending, subscriber, receiving, _) = open_with(f, &[]).await;
    (publisher, sending, subscriber, receiving)
}

pub(super) async fn open_with(
    f: &Fixture,
    additional: &[&str],
) -> (
    Client,
    sdk::Session,
    Client,
    sdk::Session,
    CanonicalClientConfig,
) {
    let capabilities = vec!["audio".into(), "video".into()];
    identities::ready_endpoint_with_capabilities(f, capabilities.clone()).await;
    let mut grants = Scope::collaboration(vec!["*".into()]);
    grants
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    for operation in additional {
        if !grants.operations.iter().any(|op| op.as_str() == *operation) {
            grants.operations.push((*operation).to_owned());
        }
    }
    let config = identities::party_with_scope(f, &f.peer.identity_id, 196, capabilities, grants);
    let tenant: sdk::TenantId = "tnt_default".parse().unwrap();
    let publisher = Client::connect(f.client.clone(), tenant.clone())
        .await
        .unwrap();
    let subscriber = Client::connect(config.clone(), tenant).await.unwrap();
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
    (publisher, sending, subscriber, receiving, config)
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

pub(super) async fn peers(
    sending: &sdk::Session,
    receiving: &sdk::Session,
) -> (sdk::Connection, sdk::Connection, sdk::ConnectionSnapshot) {
    let source = offer(
        sending,
        "audio-source",
        one(stream(
            "voice",
            Medium::Audio,
            Direction::Sendonly,
            "g.711-mu",
        )),
    )
    .await;
    let target = offer(
        receiving,
        "monitor",
        NonEmpty {
            first: stream(
                "monitor-audio",
                Medium::Audio,
                Direction::Recvonly,
                "g.711-mu",
            ),
            rest: vec![stream(
                "monitor-video",
                Medium::Video,
                Direction::Recvonly,
                "vp8",
            )],
        },
    )
    .await;
    let participant = source.refresh(options()).await.unwrap();
    (source, target, participant)
}

pub(super) async fn publish(
    sending: &sdk::Session,
    participant: &sdk::ConnectionSnapshot,
) -> sdk::Connection {
    let camera = offer(
        sending,
        "camera-source",
        one(stream(CAMERA, Medium::Video, Direction::Sendonly, "vp8")),
    )
    .await;
    let published = camera.refresh(options()).await.unwrap();
    assert_eq!(published.participant_id, participant.participant_id);
    assert_eq!(published.membership_epoch, participant.membership_epoch);
    assert_ne!(published.id, participant.id);
    eprintln!(
        "new matching camera {:?} at epoch {}",
        published.id, published.membership_epoch
    );
    camera
}
