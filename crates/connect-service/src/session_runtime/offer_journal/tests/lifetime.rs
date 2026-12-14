//! Exercise the real grant, dispatch token, writer and reader. The adapter
//! observation is a component fixture, not a media exchange.
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::{
    connection_control::OfferIntent,
    events::EventQuery,
    provisioning::{
        DeviceSpec, EndpointTransport, ProvisioningCommand as Provision, ProvisioningOutcome,
        SigningAlgorithm,
    },
};
use connect_session_runtime::{
    connection::{ConnectionFact, ConnectionState, EndpointId},
    ConnectionId, ParticipantId,
};
use connect_store::{AuthorityWait, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim, Scope};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;
mod pending;
mod publication;
mod registration;

fn planned(
    world: &TestStore,
) -> (
    connect_store::PreparedOffer,
    connect_store::PeerAuthorityGuard,
    String,
    PeerAuthorityRequest,
) {
    let initial = setup(world);
    let guest = initial
        .subjects
        .iter()
        .find(|name| *name != &world.owner)
        .unwrap();
    let now = chrono::Utc::now().timestamp();
    let store = &world.store;
    let key = store.issue(guest, Scope::operator(), now + 600).unwrap().id;
    store
        .execute(
            &key,
            &Operation::SessionControl {
                request: Request {
                    operation_id: "accept".into(),
                    conversation_id: world.conversation.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(0),
                    action: Action::Accept {
                        capabilities: json!({"audio":["opus"]}),
                    },
                },
            },
        )
        .unwrap();
    let device = DeviceSpec {
        id: "device-1".into(),
        kind: "desktop".into(),
        platform: "macos".into(),
    };
    let provision = |command| store.execute_provisioning(&world.key, command).unwrap();
    let ProvisioningOutcome::Endpoint {
        endpoint_id,
        revision,
        ..
    } = provision(Provision::Endpoint {
        operation_id: "device".into(),
        identity_id: world.owner.clone(),
        device: device.clone(),
        transport: EndpointTransport::Quic,
        address: "quic://localhost:4444".into(),
        capabilities: vec!["audio".into()],
        secret_ref: None,
    })
    else {
        panic!()
    };
    provision(Provision::VerifyEndpoint {
        operation_id: "verify".into(),
        endpoint_id,
        expected_revision: revision,
        evidence_ref: "fixture_proof".into(),
    });
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    provision(Provision::SigningKey {
        operation_id: "enroll".into(),
        identity_id: world.owner.clone(),
        credential_id: world.key.clone(),
        device_id: device.id.clone(),
        key_id: "key".into(),
        algorithm: SigningAlgorithm::EdDSA,
        public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
        not_before: now - 1,
        expires_at: now + 300,
        expected_revision: None,
    });
    store.load_runtime_memberships().unwrap();
    let request = PeerAuthorityRequest {
        credentials: vec![world.key.clone()],
        device: PeerDeviceClaim {
            id: device.id,
            kind: device.kind,
            platform: device.platform,
        },
        key_id: "key".into(),
        algorithm: "EdDSA".into(),
        command: PeerCommand::NativeConnectionOffer(OfferIntent {
            operation_id: "offer-1".into(),
            conversation_id: world.conversation.clone(),
            session_id: "session".into(),
            connection_id: "connection-1".into(),
            by_participant: None,
            expected_revision: Some(0),
            offer: json!({"substrate":"quic","capabilities":{},"streams_offered":[
                {"id":"mic","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}
            ]}),
        }),
    };
    let start = world.cursor();
    let proof = store
        .admit_peer_authority(
            &request,
            &AuthorityWait::new(std::time::Duration::from_secs(2)),
        )
        .unwrap();
    (
        store.plan_session_offer(&world.key, &proof).unwrap(),
        proof,
        start,
        request,
    )
}

async fn exercise(registered: bool, outcome: OfferOutcome) {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("lifetime.sqlite"));
    let journal = world.store.clone();
    let db = Arc::new(durable_open::open_for_store(&journal, true).unwrap());
    journal.bind_session_writer(&db).unwrap();
    crate::session_runtime::durable_keys::provision(&journal, &db, &world.owner)
        .await
        .unwrap();
    let (prepared, proof, start, _) = planned(&world);
    let events = || {
        journal
            .conversation_events(
                &world.key,
                &world.conversation,
                EventQuery {
                    after: Some(start.clone()),
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap()
            .events
            .into_iter()
            .map(|e| (e.kind, e.revision))
            .collect::<Vec<_>>()
    };
    let request = Admission::from_signed(&prepared, proof.expires_at()).unwrap();
    let Reservation::New(open) = request
        .acceptance(&db, journal.clone())
        .wait()
        .await
        .unwrap()
        .value
    else {
        panic!()
    };
    let live = readiness::register_for(&open, prepared.session_tenant().unwrap());
    open.begin().wait().await.unwrap();
    let (handle, signal) = open.begun().unwrap();
    let lease = journal
        .session_offer_lease(&prepared, &proof, db.claim_offer(handle, signal).unwrap())
        .unwrap();
    drop(proof);
    let mut observed = readiness::observation(&open);
    observed.runtime_connection_id = prepared.view().runtime_connection_id.clone();
    observed.endpoint_id = prepared.view().connection.endpoint_id.clone();
    if registered {
        open.registered(&lease).unwrap();
        assert!(open.registered(&lease).is_err());
    }
    let failed = Arc::new(FailAfterInsert(journal.clone()));
    let mut pending = if outcome == OfferOutcome::Completed {
        live.committing().unwrap();
        open.ready(failed.clone(), &observed, &readiness::bindings())
            .unwrap()
    } else {
        assert!(open
            .ready(journal.clone(), &observed, &readiness::bindings())
            .is_err());
        open.settle(failed.clone(), outcome).unwrap()
    };
    assert!(matches!(pending.wait().await, Err(durable::Error::Storage)));
    assert_eq!(events(), [("operation_accepted".into(), 1)]);
    let row = open
        .retry_selected(journal.clone())
        .unwrap()
        .wait()
        .await
        .unwrap()
        .value;
    assert!(open.registered(&lease).is_err());
    live.publish(row.clone()).unwrap();
    lease.retire();
    let mut expected = vec![
        ("operation_accepted".into(), 1),
        ("operation_updated".into(), 3),
    ];
    if registered && outcome != OfferOutcome::Unknown {
        expected.push((
            if outcome == OfferOutcome::Completed {
                "connection_ready"
            } else {
                "connection_retired"
            }
            .into(),
            1,
        ));
    }
    assert_eq!(events(), expected);
    let fact = ConnectionFact {
        connection: ConnectionId::new("connection-1").unwrap(),
        participant: ParticipantId::new(observed.participant_id).unwrap(),
        membership_epoch: observed.membership_epoch,
        endpoint: EndpointId::new(observed.endpoint_id).unwrap(),
        generation: 2,
        revision: 3,
        state: ConnectionState::Retired,
        stream_revision: None,
        replaces: None,
    };
    if matches!(outcome, OfferOutcome::Completed | OfferOutcome::Unknown) {
        let mut stale = fact.clone();
        stale.generation += 1;
        assert!(open.retire(journal.clone(), &stale).is_err());
        stale = fact.clone();
        stale.revision -= 1;
        assert!(open.retire(journal.clone(), &stale).is_err());
        stale = fact.clone();
        stale.membership_epoch += 1;
        assert!(open.retire(journal.clone(), &stale).is_err());
        assert!(matches!(
            open.retire(failed, &fact).unwrap().wait().await,
            Err(durable::Error::Storage)
        ));
        assert_eq!(events(), expected);
        open.retire(journal.clone(), &fact)
            .unwrap()
            .wait()
            .await
            .unwrap();
        expected.push(("connection_retired".into(), 2));
    }
    assert!(open.retire(journal.clone(), &fact).is_err());
    assert_eq!(events(), expected);
    let op = open.op();
    assert_eq!(
        db.read(move |r| r.operation_by_key(op))
            .await
            .unwrap()
            .value,
        Some(row)
    );
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn only_a_registered_offer_can_retire_a_connection_and_observations_commit_once() {
    exercise(false, OfferOutcome::Refused).await;
    exercise(true, OfferOutcome::Cancelled).await;
    exercise(true, OfferOutcome::Unknown).await;
    exercise(true, OfferOutcome::Completed).await;
}
