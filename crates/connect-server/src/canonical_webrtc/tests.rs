//! Real loopback ICE/DTLS and Store fences; no signaling facade or media proof.
#![allow(clippy::unwrap_used)]
use super::*;
use rvoip_webrtc::peer::RvoipPeerConnection;
pub(super) mod reservation;
use connect_protocol::{
    connection_control::OfferIntent,
    provisioning::*,
    session_control::{Action, Request},
    Limits, Operation, Outcome,
};
use connect_store::{AuthorityWait, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim, Scope};
use serde_json::json;

/// Real, distinct held Store locks. Each waiter must arm its own refused
/// lock before the test drops the writer, even if it releases immediately.
#[derive(Default)]
pub(super) struct Contention {
    reads: Mutex<std::collections::VecDeque<connect_store::AuthorityScope>>,
    blocked: tokio::sync::Notify,
}
impl Contention {
    fn hold(&self, store: &Store, count: usize) -> Vec<Arc<connect_store::AuthorityGuardSet>> {
        use connect_store::{AuthorityMode, AuthorityScope};
        let mut reads = self.reads.lock().unwrap();
        (0..count)
            .map(|index| {
                let name = format!("rtc-preparation-{index}");
                let write = AuthorityScope::identity(&name, AuthorityMode::Write).unwrap();
                reads.push_back(AuthorityScope::identity(&name, AuthorityMode::Read).unwrap());
                store.try_acquire_authority(&[write]).unwrap()
            })
            .collect()
    }

    pub(super) fn check(&self, store: &Store) -> Result<()> {
        let mut reads = self.reads.lock().unwrap();
        while let Some(scope) = reads.front() {
            if let Err(e) = store.try_acquire_authority(std::slice::from_ref(scope)) {
                self.blocked.notify_one();
                return Err(e);
            }
            reads.pop_front();
        }
        Ok(())
    }
}

struct Fixture {
    service: Arc<connect_service::Service>,
    store: Arc<Store>,
    origin: Arc<NativeMediaOrigin>,
    admin: String,
    endpoint: String,
    attempt: Option<NativeOfferLease>,
    credential: String,
    packet_scope: connect_store::PacketObserverScope,
    _temp: tempfile::TempDir,
}
impl Fixture {
    async fn new(sdp: String) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&temp.path().join("webrtc.sqlite3"), Limits::default()).unwrap(),
        );
        let identity = store.create_identity("owner").unwrap().id;
        let now = chrono::Utc::now().timestamp();
        let admin = store
            .issue(&identity, Scope::operator(), now + 3600)
            .unwrap()
            .id;
        let key = store
            .issue(
                &identity,
                Scope::collaboration(vec!["*".into()]),
                now + 3600,
            )
            .unwrap()
            .id;
        // The endpoint, Session roster and original native effect share
        // one installation. Keep its host alive until physical close.
        let service = connect_service::Service::new(store.clone());
        service.install_canonical_runtime().unwrap();
        service.activate_session_journal().await.unwrap();
        assert!(store.has_session_journal());
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Endpoint {
                    operation_id: "endpoint".into(),
                    identity_id: identity.clone(),
                    device: DeviceSpec {
                        id: "device".into(),
                        kind: "desktop".into(),
                        platform: "fixture".into(),
                    },
                    transport: EndpointTransport::Webrtc,
                    address: "https://localhost/webrtc".into(),
                    capabilities: vec!["audio".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: "verify".into(),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "controlled-store-fixture".into(),
                },
            )
            .unwrap();
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        let pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::SigningKey {
                    operation_id: "signer".into(),
                    identity_id: identity,
                    credential_id: key.clone(),
                    device_id: "device".into(),
                    key_id: "signer".into(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(pair.public_key_raw()),
                    not_before: now - 1,
                    expires_at: now + 600,
                    expected_revision: None,
                },
            )
            .unwrap();
        let Outcome::Conversation(room) = store
            .execute(
                &key,
                &Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        service
            .execute(
                key.clone(),
                Operation::SessionControl {
                    request: Request {
                        operation_id: "solo-session".into(),
                        conversation_id: room.id.clone(),
                        session_id: "session".into(),
                        by_participant: None,
                        expected_revision: None,
                        action: Action::Invite {
                            participants: vec![],
                            medium: "voice".into(),
                            intent: "conference".into(),
                            capabilities: json!({"audio":["opus"]}),
                        },
                    },
                },
            )
            .await
            .unwrap();
        let request = PeerAuthorityRequest {
            credentials: vec![key.clone()],
            device: PeerDeviceClaim {
                id: "device".into(),
                kind: "desktop".into(),
                platform: "fixture".into(),
            },
            key_id: "signer".into(),
            algorithm: "EdDSA".into(),
            command: PeerCommand::NativeConnectionOffer(OfferIntent {
                operation_id: "original-offer".into(),
                conversation_id: room.id,
                session_id: "session".into(),
                connection_id: "connection".into(),
                by_participant: None,
                expected_revision: Some(0),
                offer: json!({"substrate":"websocket+webrtc","capabilities":{"audio":["opus"]},"streams_offered":[{"id":"audio","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}],"substrate_setup":{"kind":"websocket+webrtc","sdp":sdp}}),
            }),
        };
        let proof = store
            .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(2)))
            .unwrap();
        store
            .prepare_native_offer_with_peer(&key, &proof, Some(EndpointTransport::Webrtc))
            .unwrap();
        let (lease, _) = store
            .begin_native_offer_with_peer(&key, &proof)
            .unwrap()
            .unwrap();
        let origin = store
            .native_media_origin_with_peer(&key, &proof, &lease)
            .unwrap();
        drop(proof);
        // Physical observation custody is independent of the released authority proof.
        let packet_scope = store.retain_packet_observers().unwrap();
        Self {
            service,
            store,
            origin,
            admin,
            endpoint: endpoint_id,
            attempt: Some(lease),
            credential: key,
            packet_scope,
            _temp: temp,
        }
    }

    async fn drain(self) {
        drop(self.packet_scope);
        self.service.drain_canonical_runtime().await.unwrap();
    }
}
async fn offerer() -> Arc<RvoipPeerConnection> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    RvoipPeerConnection::new(&WebRtcConfig::loopback(), PeerRole::Offerer)
        .await
        .unwrap()
}
async fn available(semaphore: &tokio::sync::Semaphore) {
    let permit = tokio::time::timeout(Duration::from_secs(3), semaphore.acquire())
        .await
        .unwrap()
        .unwrap();
    drop(permit);
    assert_eq!(semaphore.available_permits(), 1);
}
async fn start(
    f: &mut Fixture,
    slots: &Arc<tokio::sync::Semaphore>,
    physical: &CancellationToken,
) -> Peer {
    Peer::start(
        f.store.clone(),
        f.origin.clone(),
        f.attempt.take().unwrap(),
        WebRtcConfig::loopback(),
        physical,
        slots.clone().acquire_owned().await.unwrap(),
        Instant::now() + Duration::from_secs(10),
    )
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_bound_peer_completes_actual_dtls_and_original_close_releases_capacity() {
    let caller = offerer().await;
    let mut f = Fixture::new(caller.create_offer_and_gather().await.unwrap()).await;
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let physical = CancellationToken::new();
    let reserve = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = reserve.local_addr().unwrap();
    drop(reserve);
    let mut config = WebRtcConfig::loopback();
    config.udp_bind = address.to_string();
    let peer = Peer::start(
        f.store.clone(),
        f.origin.clone(),
        f.attempt.take().unwrap(),
        config,
        &physical,
        slots.clone().acquire_owned().await.unwrap(),
        Instant::now() + Duration::from_secs(10),
    );
    let answer = peer
        .answer_sdp(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(slots.available_permits(), 0);
    assert!(
        std::net::UdpSocket::bind(address).is_err(),
        "configured peer must actually own its UDP port"
    );
    assert!(!caller.is_connected());
    caller.set_remote_answer(&answer).await.unwrap();
    let (a, b) = tokio::join!(
        caller.wait_connected(Duration::from_secs(5)),
        peer.wait_connected(Instant::now() + Duration::from_secs(5))
    );
    a.unwrap();
    b.unwrap();
    assert!(caller.is_connected());
    assert_eq!(peer.original_attempt().operation_id(), "original-offer");
    let gate = Arc::new(CloseGate::default());
    *peer.close_gate.lock().unwrap() = Some(gate.clone());
    let mut close = Box::pin(peer.shutdown());
    assert!(futures_util::poll!(close.as_mut()).is_pending());
    drop(close);
    tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(
        slots.available_permits(),
        0,
        "pending actual close must retain capacity"
    );
    assert!(
        std::net::UdpSocket::bind(address).is_err(),
        "pending close must retain its actual UDP socket"
    );
    gate.release.notify_one();
    peer.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
    available(&slots).await;
    let reclaimed =
        std::net::UdpSocket::bind(address).expect("confirmed peer close releases its UDP port");
    drop(reclaimed);
    assert!(peer
        .answer_sdp(Instant::now() + Duration::from_secs(1))
        .await
        .is_err());
    assert!(!physical.is_cancelled());
    caller.close().await.unwrap();
    // ICE/DTLS and cleanup do not manufacture a durable media-ready outcome.
    let record = f
        .store
        .execute_operation_action(
            &f.credential,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "original-offer".into(),
            },
        )
        .unwrap();
    assert_eq!(
        record.state,
        connect_protocol::transitions::OperationState::Preparing
    );
    assert_eq!(record.effects.len(), 1);
    assert!(record.result.is_none());
    f.drain().await;
}

/// An early observer can see the driver loss before cleanup. A delayed
/// observer must get the same answer after both futures are ready. A local
/// shutdown of a connected peer never manufactures that transport edge.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_retirement_distinguishes_driver_loss_from_local_shutdown_through_join() {
    use connect_service::canonical_webrtc::Attempt;
    use rvoip_core::ids::ConnectionId;
    for failed in [false, true] {
        let caller = offerer().await;
        let mut f = Fixture::new(caller.create_offer_and_gather().await.unwrap()).await;
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let physical = CancellationToken::new();
        let (reservation, binding) = reservation::Reservation::new(
            &physical,
            slots.clone().acquire_owned().await.unwrap(),
            ConnectionId::from_string(f.origin.runtime_connection_id().to_owned()),
        );
        let lease = f.attempt.take().unwrap();
        let witness = OfferWitness::for_test(&f.origin, &binding, &lease).unwrap();
        let peer = Peer::start_scoped(
            f.store.clone(),
            f.origin.clone(),
            witness,
            WebRtcConfig::loopback(),
            &physical,
            binding.clone(),
            Instant::now() + Duration::from_secs(10),
            ReadContext::new(None),
            Some(reservation),
        );
        let answer = peer
            .answer_sdp(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        caller.set_remote_answer(&answer).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, b) = tokio::join!(
            caller.wait_connected(Duration::from_secs(5)),
            peer.wait_connected(deadline),
        );
        a.unwrap();
        b.unwrap();
        let driver = binding
            .peer(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        assert!(driver.is_connected());
        let gate = Arc::new(CloseGate::default());
        *peer.close_gate.lock().unwrap() = Some(gate.clone());
        let attempt = signaling::owned_for_test(peer);
        let mut delayed = attempt.retirement_was_transport_loss();
        assert!(futures_util::poll!(delayed.as_mut()).is_pending());
        if failed {
            driver.inject_failure_for_test();
        } else {
            let mut close = attempt.shutdown();
            assert!(futures_util::poll!(close.as_mut()).is_pending());
        }
        tokio::time::timeout(Duration::from_secs(3), gate.entered.notified())
            .await
            .unwrap();
        assert_eq!(slots.available_permits(), 0);
        let mut joined = attempt.closed();
        assert!(futures_util::poll!(joined.as_mut()).is_pending());
        let mut early = attempt.retirement_was_transport_loss();
        if failed {
            assert!(tokio::time::timeout(Duration::from_secs(1), early)
                .await
                .unwrap());
        } else {
            assert!(futures_util::poll!(early.as_mut()).is_pending());
        }
        gate.release.notify_one();
        tokio::time::timeout(Duration::from_secs(3), joined)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delayed.await, failed);
        assert_eq!(attempt.retirement_was_transport_loss().await, failed);
        attempt.shutdown().await.unwrap();
        assert_eq!(attempt.retirement_was_transport_loss().await, failed);
        assert!(!physical.is_cancelled());
        available(&slots).await;
        caller.close().await.unwrap();
        f.drain().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_endpoint_revocation_retires_idle_dtls_owner_without_retaining_a_reader() {
    let caller = offerer().await;
    let mut f = Fixture::new(caller.create_offer_and_gather().await.unwrap()).await;
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let physical = CancellationToken::new();
    let peer = start(&mut f, &slots, &physical).await;
    peer.answer_sdp(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "revoke".into(),
                endpoint_id: f.endpoint.clone(),
                expected_revision: 1,
            },
        )
        .unwrap();
    available(&slots).await;
    assert!(peer
        .answer_sdp(Instant::now() + Duration::from_secs(1))
        .await
        .is_err());
    assert!(peer
        .wait_connected(Instant::now() + Duration::from_secs(1))
        .await
        .is_err());
    peer.shutdown().await.unwrap();
    caller.close().await.unwrap();
    f.drain().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_answer_wait_owner_drop_and_physical_loss_drain_original_workers() {
    for physical_loss in [false, true] {
        let caller = offerer().await;
        let mut f = Fixture::new(caller.create_offer_and_gather().await.unwrap()).await;
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let physical = CancellationToken::new();
        let peer = start(&mut f, &slots, &physical).await;
        // Cancelling an observation does not take the original owned attempt.
        let mut answer = Box::pin(peer.answer_sdp(Instant::now() + Duration::from_secs(5)));
        let _ = futures_util::poll!(answer.as_mut());
        drop(answer);
        assert_eq!(peer.original_attempt().operation_id(), "original-offer");
        if physical_loss {
            physical.cancel();
            peer.shutdown().await.unwrap();
        } else {
            drop(peer);
        }
        available(&slots).await;
        caller.close().await.unwrap();
        f.drain().await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_installation_unoffered_media_and_deadline_refuse_with_original_custody() {
    let caller = offerer().await;
    let sdp = caller.create_offer_and_gather().await.unwrap();
    let mut one = Fixture::new(sdp.clone()).await;
    let two = Fixture::new(sdp).await;
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let physical = CancellationToken::new();
    let peer = Peer::start(
        two.store.clone(),
        one.origin.clone(),
        one.attempt.take().unwrap(),
        WebRtcConfig::loopback(),
        &physical,
        slots.clone().acquire_owned().await.unwrap(),
        Instant::now() + Duration::from_secs(10),
    );
    assert_eq!(
        peer.answer_sdp(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap_err()
            .code,
        "forbidden"
    );
    peer.shutdown().await.unwrap();
    available(&slots).await;
    caller.close().await.unwrap();
    one.drain().await;
    two.drain().await;
    let av = offerer().await;
    av.add_local_video_track().await.unwrap();
    let mut f = Fixture::new(av.create_offer_and_gather().await.unwrap()).await;
    let peer = start(&mut f, &slots, &physical).await;
    assert_eq!(
        peer.answer_sdp(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap_err()
            .code,
        "incompatible-capabilities"
    );
    peer.shutdown().await.unwrap();
    available(&slots).await;
    av.close().await.unwrap();
    f.drain().await;
    for too_far in [false, true] {
        let caller = offerer().await;
        let mut f = Fixture::new(caller.create_offer_and_gather().await.unwrap()).await;
        let deadline = if too_far {
            Instant::now() + Duration::from_secs(31)
        } else {
            Instant::now() - Duration::from_millis(1)
        };
        let peer = Peer::start(
            f.store.clone(),
            f.origin.clone(),
            f.attempt.take().unwrap(),
            WebRtcConfig::loopback(),
            &physical,
            slots.clone().acquire_owned().await.unwrap(),
            deadline,
        );
        assert_eq!(
            peer.answer_sdp(Instant::now() + Duration::from_secs(5))
                .await
                .unwrap_err()
                .code,
            "invalid-request"
        );
        assert_eq!(peer.original_attempt().operation_id(), "original-offer");
        peer.shutdown().await.unwrap();
        available(&slots).await;
        caller.close().await.unwrap();
        f.drain().await;
    }
}

#[tokio::test]
async fn original_metadata_wait_sleeps_until_release_and_never_retries_an_unowned_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize(&dir.path().join("rtc-wait.sqlite3"), Default::default()).unwrap();
    let contention = Contention::default();
    let held = contention.hold(&store, 1);
    let stop = CancellationToken::new();
    let calls = std::cell::Cell::new(0);
    let until = Instant::now() + Duration::from_secs(30);
    let wait = bounded_read(&stop, until, || {
        calls.set(calls.get() + 1);
        contention.check(&store)
    });
    tokio::pin!(wait);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), wait.as_mut())
            .await
            .is_err()
    );
    assert_eq!(calls.get(), 1, "no periodic metadata reads");
    drop(held);
    wait.await.unwrap();
    assert_eq!(calls.get(), 2);
    let failure = bounded_read::<()>(&stop, until, || {
        calls.set(calls.get() + 1);
        Err(Error::storage())
    })
    .await
    .unwrap_err();
    assert_eq!(failure.code, "storage-unavailable");
    assert_eq!(
        calls.get(),
        3,
        "no synthetic release for an unsignalled error"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_metadata_contention_keeps_one_original_peer_and_attempt() {
    let caller = offerer().await;
    let mut f = Fixture::new(caller.create_offer_and_gather().await.unwrap()).await;
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let physical = CancellationToken::new();
    let context = ReadContext::new(None);
    let held = context.contention.hold(&f.store, 8);
    let peer = Peer::start_fixture_scoped(
        f.store.clone(),
        f.origin.clone(),
        f.attempt.take().unwrap(),
        WebRtcConfig::loopback(),
        &physical,
        slots.clone().acquire_owned().await.unwrap(),
        Instant::now() + Duration::from_secs(5),
        context.clone(),
    );
    for guard in held {
        tokio::time::timeout(
            Duration::from_secs(2),
            context.contention.blocked.notified(),
        )
        .await
        .expect("waiter never reached the next real holder");
        drop(guard);
    }
    let answer = peer
        .answer_sdp(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    assert!(context.contention.reads.lock().unwrap().is_empty());
    caller.set_remote_answer(&answer).await.unwrap();
    let (remote, local) = tokio::join!(
        caller.wait_connected(Duration::from_secs(3)),
        peer.wait_connected(Instant::now() + Duration::from_secs(3))
    );
    remote.unwrap();
    local.unwrap();
    let record = f
        .store
        .execute_operation_action(
            &f.credential,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "original-offer".into(),
            },
        )
        .unwrap();
    assert_eq!(record.effects.len(), 1);
    assert_eq!(
        record.state,
        connect_protocol::transitions::OperationState::Preparing
    );
    assert!(record.result.is_none());
    peer.shutdown().await.unwrap();
    available(&slots).await;
    assert!(!physical.is_cancelled());
    caller.close().await.unwrap();
    f.drain().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_metadata_never_outlives_original_deadline_or_physical_source() {
    let caller = offerer().await;
    let sdp = caller.create_offer_and_gather().await.unwrap();
    for cancel in [false, true] {
        let mut f = Fixture::new(sdp.clone()).await;
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let physical = CancellationToken::new();
        let context = ReadContext::new(None);
        let _held = context.contention.hold(&f.store, 1);
        let deadline = Instant::now() + Duration::from_millis(if cancel { 1000 } else { 40 });
        let peer = Peer::start_fixture_scoped(
            f.store.clone(),
            f.origin.clone(),
            f.attempt.take().unwrap(),
            WebRtcConfig::loopback(),
            &physical,
            slots.clone().acquire_owned().await.unwrap(),
            deadline,
            context,
        );
        if cancel {
            physical.cancel();
        }
        let error = peer
            .answer_sdp(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap_err();
        if !cancel {
            assert_eq!(error.code, "timeout");
        }
        peer.shutdown().await.unwrap();
        available(&slots).await;
        assert_eq!(peer.original_attempt().operation_id(), "original-offer");
        assert!(!caller.is_connected());
        assert_eq!(physical.is_cancelled(), cancel);
        drop(_held);
        f.drain().await;
    }
    caller.close().await.unwrap();
}

#[test]
fn signaling_host_refuses_unimplemented_trickle_and_unbounded_or_ambiguous_profiles() {
    use rvoip_core::capability::CodecInfo;
    assert!(SignalingHost::new(WebRtcConfig::loopback(), 1).is_err());
    let mut config = WebRtcConfig::loopback();
    config.capabilities.audio_codecs = vec![CodecInfo::from_name_with_defaults("g.711-mu")];
    assert!(SignalingHost::new(config.clone(), 0).is_err());
    assert!(SignalingHost::new(config.clone(), 513).is_err());
    let host = SignalingHost::new(config.clone(), 1).unwrap();
    assert_eq!(host.available_slots(), 1);
    config.trickle_ice = true;
    assert!(SignalingHost::new(config, 1).is_err());
}
