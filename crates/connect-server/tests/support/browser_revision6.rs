//! Revision 6 shared methods and solo admission through the production
//! browser SDK on real WebTransport, with allowed and then revoked
//! enrollments. Evidence for ALIGN-013 and ALIGN-018 on the browser target.
use super::*;
use rcgen::PublicKeyData;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use sha2::{Digest, Sha256};

/// No outcome may accept a replay or disclose the original.
fn safe(value: &Value, call: &str) {
    assert!(value["kind"].is_string(), "{call}: {value}");
    assert_ne!(value["accepted"], true, "{call}: {value}");
    assert_ne!(value["observation"], true, "{call} disclosed the original");
}

/// The one answer for a read, and for a call never sent, on the retired peer.
fn refused(value: &Value) -> bool {
    value["kind"] == "authentication" && value["certainty"] == "refused"
}

/// Definite, never uncertain, for a fresh connection: refused after submission,
/// or refused while it opens (not-submitted / read-only).
fn definite(value: &Value) -> bool {
    value["kind"] == "authentication"
        && ["refused", "not-submitted", "read-only"]
            .contains(&value["certainty"].as_str().unwrap_or_default())
}

async fn bearer(h: &Hosted, credential: &str) -> connect_client::canonical::CanonicalHttpClient {
    let mut config = canonical_http_config(&h.f);
    config.credential = credential.into();
    connect_client::canonical::CanonicalHttpClient::open(config)
        .await
        .unwrap()
}

async fn operation(
    client: &mut connect_client::canonical::CanonicalHttpClient,
    cid: &str,
    operation: &str,
) -> Value {
    let reply = client
        .operation_get(
            operation,
            connect_client::canonical::CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let value = serde_json::to_value(reply).unwrap();
    assert!(
        value["record_id"].is_string(),
        "{operation} has a committed record"
    );
    value
}

async fn record(
    client: &mut connect_client::canonical::CanonicalHttpClient,
    cid: &str,
    name: &str,
) -> Value {
    operation(client, cid, name).await["record_id"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Explicit owned Chrome and built production browser SDK"]
async fn installed_chrome_revision_6_methods_and_solo_admission_with_revoked_replay() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let h = Hosted::with_origins(&[origin.clone()]).await;
    let page = enrollment_browser::page(listener, &h, origin.clone()).await;
    let key = rcgen::KeyPair::from_pem(&std::fs::read_to_string(&h.f.config.private_key).unwrap())
        .unwrap();
    let spki = base64::engine::general_purpose::STANDARD
        .encode(Sha256::digest(key.subject_public_key_info()));
    let certificate = CertificateDer::from_pem_file(&h.f.config.certificate).unwrap();
    let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(certificate.as_ref()));
    let profile = h.f.temp.path().join("owned-revision6-browser");
    std::fs::create_dir(&profile).unwrap();
    let mut chrome = enrollment_browser::launch(
        &profile,
        &h.f.temp.path().join("revision6-chrome.log"),
        &spki,
    );
    let port = enrollment_browser::debug_port(&mut chrome, &profile).await;
    let c = &h.f.client;
    let config = json!({"actors":[],"suffix":uuid::Uuid::new_v4().simple().to_string(),"identity_id":c.identity_id,"recipient_id":h.f.peer.identity_id,"api_origin":h.url(HttpSurface::Application,""),"wt_url":h.f.server.webtransport_url,"wss_url":h.f.server.websocket_url,"certificate_sha256":hash,"server_keyid":c.server_key_id,"server_public_raw":URL_SAFE_NO_PAD.encode(std::fs::read(&c.server_public_key).unwrap()),"server_not_before":c.server_key_not_before.timestamp(),"server_expires_at":c.server_key_expires_at.timestamp()});
    let result = enrollment_browser::run(
        &h,
        port,
        &format!("{origin}/revision6-browser"),
        config,
        "revision6-browser",
    )
    .await;
    eprintln!("revision6-browser {result}");
    let r = &result["result"];
    let solo = &r["solo"];
    assert_eq!(solo["state"], "accepted", "{solo}");
    assert_eq!(solo["topology_revision"], 0);
    assert_eq!(solo["record_id"], solo["replay_record_id"]);
    assert_ne!(solo["reopen"]["accepted"], true, "{solo}");
    let cid = solo["cid"].as_str().unwrap();
    // Current authority reads the same committed records and epochs over HTTP.
    let mut owner = bearer(&h, &h.f.client.credential).await;
    let mut peer = bearer(&h, &h.f.peer.credential).await;
    assert_eq!(
        solo["record_id"],
        record(&mut owner, cid, "browser-solo").await
    );
    assert_eq!(
        r["allowed"]["read_record"],
        record(&mut peer, cid, "browser-read").await
    );
    assert_eq!(
        r["allowed"]["close_record"],
        record(&mut owner, cid, "browser-close").await
    );
    let server = owner
        .conversation_snapshot(cid, serde_json::from_value(json!({"limit":100})).unwrap())
        .await
        .unwrap();
    assert!(!server.has_more);
    let epoch = |participant: &Value| {
        server
            .items
            .iter()
            .find(|e| e["kind"] == "participant" && &e["data"]["participant_id"] == participant)
            .expect("server participant")["data"]["membership_epoch"]
            .clone()
    };
    assert_eq!(solo["issuer_epoch"], epoch(&solo["issuer_participant"]));
    assert_eq!(r["allowed"]["read_epoch"], epoch(&solo["target"]));
    let admitted = server
        .items
        .iter()
        .filter(|e| e["kind"] == "session_participant" && e["data"]["session_id"] == "browser-solo")
        .collect::<Vec<_>>();
    assert_eq!(admitted.len(), 1);
    assert_eq!(
        admitted[0]["data"]["participant_id"],
        solo["issuer_participant"]
    );
    assert_eq!(
        admitted[0]["data"]["membership_epoch"],
        solo["issuer_epoch"]
    );
    // The revoked replays changed neither the operations nor the conversation.
    let conversation = server
        .items
        .iter()
        .find(|e| e["kind"] == "conversation")
        .expect("server conversation");
    assert!(r["conversation_revision"].is_u64());
    assert_eq!(conversation["data"]["revision"], r["conversation_revision"]);
    for (client, name, revision) in [
        (&mut peer, "browser-read", &r["allowed"]["read_revision"]),
        (&mut owner, "browser-close", &r["allowed"]["close_revision"]),
    ] {
        assert!(revision.is_u64(), "{name}");
        assert_eq!(&operation(client, cid, name).await["revision"], revision);
    }
    assert_eq!(r["allowed"]["history"], json!(["browser-message"]));
    assert_eq!(r["allowed"]["read_message"], "browser-message");
    assert_eq!(r["allowed"]["read_participant"], solo["target"]);
    assert_eq!(r["allowed"]["closed_id"], cid);
    let mut indefinite = Vec::new();
    for side in ["peer_end", "owner_end"] {
        let reads = r[side].as_array().expect("reads until the end");
        for value in reads {
            safe(value, &format!("browser {side}"));
            // A read changes nothing: sent or not, it is refused.
            if !refused(value) {
                indefinite.push(format!("{side}: {value}"));
            }
        }
        assert_eq!(
            reads.last().unwrap()["answered"],
            false,
            "{side}: the client never reported its own end"
        );
    }
    // Both clients know their authority ended, so none of these was sent.
    for call in [
        "history",
        "read_replay",
        "close_replay",
        "read_restore",
        "close_restore",
    ] {
        let value = &r["revoked"][call];
        safe(value, &format!("browser open {call}"));
        if !refused(value) || value["answered"] != false {
            indefinite.push(format!("{call}: {value}"));
        }
    }
    let fresh = r["fresh"].as_object().unwrap();
    assert!(!fresh.is_empty());
    for (call, value) in fresh {
        safe(value, &format!("browser fresh {call}"));
        assert!(definite(value), "browser fresh {call}: {value}");
    }
    drop(chrome);
    page.stop.cancel();
    page.task.await.unwrap();
    h.f.server.shutdown().await.unwrap();
    // Last, so that a failure here still leaves evidence for every target.
    assert!(
        indefinite.is_empty(),
        "the connection open at revocation gave no definite refusal: {indefinite:#?}"
    );
}
