//! Actual owned browser handoff from an independently prepared synthetic target.
use super::journal_facts::Journal;
use super::*;
use rcgen::PublicKeyData;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use sha2::{Digest, Sha256};
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Explicit owned Chrome and built production browser SDK"]
async fn installed_chrome_prepared_handoff_switches_decoded_audio_on_wt_and_wss() {
    run_handoff(false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Explicit owned Chrome and built production browser SDK"]
async fn installed_chrome_fallback_decodes_public_audio() {
    run_handoff(true, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Explicit owned Chrome and built production browser SDK"]
async fn installed_chrome_prepared_subscription_refusals_preserve_public_audio() {
    run_handoff(false, true).await;
}
async fn run_handoff(audio_probe: bool, privacy_probe: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .try_init();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let h = Hosted::with_rtc_origins(
        &[origin.clone()],
        Some((
            connect_server::canonical_webrtc::CanonicalWebRtcProfile::Opus,
            3,
        )),
    )
    .await;
    // Isolated host provisioning creates only the synthetic target Identity.
    // All room/session/offer/handoff behavior below uses public browser clients.
    let target =
        h.f.server
            .store
            .create_identity("owned-browser-handoff-target")
            .unwrap()
            .id;
    let page =
        enrollment_browser::page_with_handoff(listener, &h, origin.clone(), Some(target.clone()))
            .await;
    let key = rcgen::KeyPair::from_pem(&std::fs::read_to_string(&h.f.config.private_key).unwrap())
        .unwrap();
    let spki = base64::engine::general_purpose::STANDARD
        .encode(Sha256::digest(key.subject_public_key_info()));
    let certificate = CertificateDer::from_pem_file(&h.f.config.certificate).unwrap();
    let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(certificate.as_ref()));
    let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let profile = h.f.temp.path().join("owned-handoff-browser");
    std::fs::create_dir(&profile).unwrap();
    let mut chrome =
        enrollment_browser::launch(&profile, &h.f.temp.path().join("handoff-chrome.log"), &spki);
    let port = enrollment_browser::debug_port(&mut chrome, &profile).await;
    let c = &h.f.client;
    let config = json!({"wss_audio_probe":audio_probe,"privacy_probe":privacy_probe,"actors":[],"suffix":uuid::Uuid::new_v4().simple().to_string(),"identity_id":c.identity_id,"recipient_id":h.f.peer.identity_id,"handoff_identity":target,"api_origin":h.url(HttpSurface::Application,""),"wt_url":h.f.server.webtransport_url,"wss_url":h.f.server.websocket_url,"unreachable_wt_url":format!("https://{}/connect",blackhole.local_addr().unwrap()),"certificate_sha256":hash,"server_keyid":c.server_key_id,"server_public_raw":URL_SAFE_NO_PAD.encode(std::fs::read(&c.server_public_key).unwrap()),"server_not_before":c.server_key_not_before.timestamp(),"server_expires_at":c.server_key_expires_at.timestamp()});
    let result = enrollment_browser::run(
        &h,
        port,
        &format!("{origin}/handoff-browser"),
        config,
        if audio_probe {
            "audio-browser"
        } else if privacy_probe {
            "privacy-browser"
        } else {
            "handoff-browser"
        },
    )
    .await;
    if audio_probe {
        assert_eq!(result["result"]["reports"].as_array().unwrap().len(), 1);
        assert_eq!(result["result"]["original_mutations"], 9);
        let journal = Journal::read(&h.f.config.database);
        assert!(journal.movements("session.handoff").is_empty());
        let offers = journal.commands("ConnectionOffer");
        assert_eq!(offers.iter().filter(|c| c.completed()).count(), 2);
    } else if privacy_probe {
        assert_eq!(result["result"]["reports"].as_array().unwrap().len(), 2);
        assert_eq!(result["result"]["original_mutations"], 24);
        let journal = Journal::read(&h.f.config.database);
        assert!(journal.movements("session.handoff").is_empty());
        let offers = journal.commands("ConnectionOffer");
        assert_eq!(offers.iter().filter(|c| c.completed()).count(), 6);
        preparation_refused(&journal);
    } else {
        assert_eq!(result["result"]["reports"].as_array().unwrap().len(), 2);
        assert_eq!(result["result"]["original_mutations"], 32);
        {
            for report in result["result"]["reports"].as_array().unwrap() {
                assert_eq!(report["foreignCaptureRefused"], true);
                assert_eq!(report["postControlRevisions"].as_array().unwrap().len(), 2);
                assert_eq!(report["descriptorContinuity"].as_array().unwrap().len(), 2);
                assert_eq!(report["gateResourceRevisions"].as_array().unwrap().len(), 2);
            }
            let journal = Journal::read(&h.f.config.database);
            let updates = journal.commands("ConnectionUpdate");
            assert_eq!(updates.iter().filter(|c| c.completed()).count(), 4);
            let offers = journal.commands("ConnectionOffer");
            assert_eq!(offers.len(), 6);
            assert!(offers.iter().all(|c| c.completed()));
            let prepared = offers
                .iter()
                .map(|c| c.payload()["handoff_preparation"].clone());
            let prepared: Vec<_> = prepared.filter(|v| !v.is_null()).collect();
            assert_eq!(prepared.len(), 2);
            assert!(prepared
                .iter()
                .all(|v| v["profile"] == "connect-handoff-preparation-v1"));
            preparation_refused(&journal);
            assert!(journal.movements("session.consult").is_empty());
            let handoffs = journal.movements("session.handoff");
            assert_eq!(handoffs.len(), 4);
            for (name, states, problem) in handoffs {
                if name.starts_with("handoff-wrong-policy-") {
                    assert_eq!(states, ["accepted", "failed"]);
                    assert_eq!(
                        problem,
                        json!({"code":"forbidden","source":"native-handoff"})
                    );
                    assert_eq!(journal.applied(&name), 0);
                } else {
                    assert!(name.starts_with("handoff-switch-"));
                    assert_eq!(states.first().unwrap(), "accepted");
                    assert_eq!(states.iter().filter(|v| *v == "completed").count(), 1);
                    assert_eq!(states.last().unwrap(), "completed");
                    assert!(problem.is_null());
                    assert_eq!(journal.applied(&name), 1);
                }
            }
        }
    }
    drop(chrome);
    drop(blackhole);
    page.stop.cancel();
    page.task.await.unwrap();
    h.f.server.shutdown().await.unwrap();
}
/// Nobody hears the prepared device, and it hears nobody, before the handoff.
fn preparation_refused(journal: &Journal) {
    let subscriptions = journal.commands("StreamSubscribe");
    let early: Vec<_> = subscriptions
        .iter()
        .filter(|c| {
            ["handoff-public-to-prepared-", "handoff-prepared-to-public-"]
                .iter()
                .any(|name| c.original.starts_with(name))
        })
        .collect();
    assert_eq!(early.len(), 4);
    assert!(early.iter().all(|c| c.failed("Forbidden")));
}
