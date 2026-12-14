//! Actual signed native capability IO with bounded QUIC receive credit.
use super::*;
#[path = "capability_quic/peer.rs"]
mod peer;
pub(super) use peer::NativePeer;
use peer::WINDOW;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_capability_partial_quic_write_keeps_both_authorities_until_sink_retirement(
) {
    partial_case(Mode::Deadline).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_capability_healthy_partial_quic_write_finishes_before_latest_descriptor_and_keeps_peer_usable(
) {
    partial_case(Mode::Complete).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_capability_recipient_revoke_waits_for_actual_partial_writer_and_preserves_other_physical_peers(
) {
    partial_case(Mode::RecipientRevoke).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_capability_source_revoke_waits_for_actual_partial_writer_and_blocks_further_advertisements(
) {
    partial_case(Mode::SourceRevoke).await;
}
enum Mode {
    Complete,
    Deadline,
    RecipientRevoke,
    SourceRevoke,
}
async fn partial_case(mode: Mode) {
    let complete = matches!(mode, Mode::Complete);
    let revoke_recipient = matches!(mode, Mode::RecipientRevoke);
    let revoke_source = matches!(mode, Mode::SourceRevoke);
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 12).await;
        let (mut scene, ()) =
            codecs::setup_started(f, (), "codec-target-offer", "codec-source-offer").await;
        let config = party_with_capabilities(
            &scene.f,
            &scene.f.peer.identity_id,
            104,
            true,
            vec!["audio".into()],
        );
        let mut peer = NativePeer::open(&config).await;
        peer.native(&scene.cid).await;
        wait_native_operation(
            &scene.f,
            &config.credential,
            &scene.cid,
            "capability-slow-offer",
        )
        .await;
        // Complete all original control bytes before deliberately stopping reads.
        peer.barrier().await;
        let mut descriptor = json!({"audio_codecs":[{"name":"pcmu","params":{}}],"future":{}});
        for i in 0..8 {
            descriptor["future"][format!("bounded_{i}")] = json!("x".repeat(1500));
        }
        let pid = super::capabilities::participant(&scene.f, "codec-target");
        assert_eq!(
            scene.clients[1]
                .advertise_native_capabilities(
                    super::capabilities::scope(&scene.cid, "blocked-descriptor", 2),
                    &pid,
                    descriptor.clone(),
                    "endpoint-change",
                )
                .await
                .unwrap()
                .state,
            rvoip_uctp::v2::payloads::OperationState::Completed
        );
        let length = peer.prefix().await;
        assert!(
            length > WINDOW as usize * 2,
            "expected actual large descriptor frame: {length}"
        );
        let latest = json!({"audio_codecs":[],"future":{"latest_after_blocked":true}});
        if complete {
            assert_eq!(
                scene.clients[1]
                    .advertise_native_capabilities(
                        super::capabilities::scope(&scene.cid, "blocked-latest-descriptor", 2),
                        &pid,
                        latest.clone(),
                        "network-adapt",
                    )
                    .await
                    .unwrap()
                    .state,
                rvoip_uctp::v2::payloads::OperationState::Completed
            );
        }
        let scopes = [&scene.f.client.identity_id, &config.identity_id]
            .into_iter()
            .map(|id| AuthorityScope::identity(id, AuthorityMode::Write).unwrap())
            .collect::<Vec<_>>();
        for scope in &scopes {
            assert!(
                matches!(scene.f.server.store.try_acquire_authority(std::slice::from_ref(scope)),Err(e) if e.code=="authority-busy"),
                "partial reliable write lost source or recipient authority custody"
            );
        }
        let store = scene.f.server.store.clone();
        let admin = store.authenticate(&scene.f.admin).unwrap();
        let credential = store
            .authenticate(if revoke_source {
                &scene.f.client.credential
            } else {
                &config.credential
            })
            .unwrap()
            .credential_id;
        let retiring_credential = credential.clone();
        let writing = tokio::task::spawn_blocking(move || {
            if revoke_recipient || revoke_source {
                store.revoke(&admin, &retiring_credential).unwrap();
            } else {
                let held = store
                    .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(5)))
                    .unwrap();
                drop(held);
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !writing.is_finished(),
            "authority writer overtook unfinished real IO"
        );
        if complete {
            let frame = peer.frame(Some(length)).await;
            assert_eq!(frame.kind(), "capability.advertise");
            assert_eq!(frame.original()["connid"], "codec-target");
            assert_eq!(frame.original()["payload"]["capabilities"], descriptor);
        }
        tokio::time::timeout(Duration::from_secs(3), writing)
            .await
            .unwrap()
            .unwrap();
        if revoke_recipient || revoke_source {
            assert!(scene.f.server.store.revalidate(&credential).is_err());
        }
        if complete {
            let frame = peer.control().await;
            assert_eq!(frame.kind(), "capability.advertise");
            assert_eq!(frame.original()["payload"]["capabilities"], latest);
            peer.barrier().await;
        } else {
            let mut body = vec![0; length];
            assert!(
                matches!(
                    tokio::time::timeout(Duration::from_secs(3), peer.reader.read_exact(&mut body))
                        .await,
                    Ok(Err(_))
                ),
                "abandoned partial frame remained readable after custody release"
            );
        }
        drop(peer);
        if revoke_source {
            // The normal recipient may have finished the old hint before
            // revocation queued, or its fresh admission may be fenced out.
            // A completed declaration does not guarantee remote delivery.
            let id = scene.clients[0].keepalive().await.unwrap();
            let mut prior = 0;
            loop {
                let frame = scene.clients[0].receive().await.unwrap();
                match frame.kind() {
                    "ack" => {
                        assert_eq!(frame.original()["in_reply_to"], id);
                        break;
                    }
                    "capability.advertise" => {
                        prior += 1;
                        assert!(prior <= 1);
                        assert_eq!(frame.original()["connid"], "codec-target");
                        assert_eq!(frame.original()["payload"]["capabilities"], descriptor);
                        lifecycle::observe(algorithm, &frame);
                    }
                    "connection.ready" | "stream.opened" | "stream.closed"
                    | "connection.quality" => {}
                    _ => panic!(
                        "unexpected frame after source revocation: {:?}",
                        frame.original()
                    ),
                }
            }
            assert!(scene.clients[1]
                .advertise_native_capabilities(
                    super::capabilities::scope(&scene.cid, "post-source-revoke", 2),
                    &pid,
                    json!({"future":{"forbidden_after_revoke":true}}),
                    "endpoint-change",
                )
                .await
                .is_err());
            for _ in 0..3 {
                super::capabilities::barrier_without_advertisement(&mut scene.clients[0]).await;
            }
        } else {
            // This separate original peer remains current when only the slow
            // physical destination retires, and receives its complete hint.
            loop {
                let frame =
                    super::capabilities::next_advertisement(&mut scene.clients[0], algorithm).await;
                assert_eq!(frame.original()["connid"], "codec-target");
                if !complete || frame.original()["payload"]["capabilities"] == latest {
                    break;
                }
                assert_eq!(frame.original()["payload"]["capabilities"], descriptor);
            }
            assert_audio_reaches_other_participant(
                &mut scene.clients,
                scene.sh,
                &[scene.th],
                93000,
            )
            .await;
            scene.clients.swap(0, 1);
            assert_audio_reaches_other_participant(
                &mut scene.clients,
                scene.th,
                &[scene.sh],
                94000,
            )
            .await;
        }
        for client in scene.clients {
            client.shutdown().await.unwrap();
        }
        scene.f.server.shutdown().await.unwrap();
    }
}
