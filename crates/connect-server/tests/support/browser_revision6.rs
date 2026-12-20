//! Revision 6 shared methods and solo admission through the production
//! browser SDK on real WebTransport, with allowed and then revoked
//! enrollments. Evidence for ALIGN-013 and ALIGN-018 on the browser target.
use super::*;
use rcgen::PublicKeyData;
use rustls::pki_types::{pem::PemObject, CertificateDer};
use sha2::{Digest, Sha256};

/// A definite refusal: what a replay on a new connection must receive.
fn refused(value: &Value, call: &str) {
    assert_eq!(value["kind"], "authentication", "{call}: {value}");
    // Definite, never uncertain: refused after submission, or refused while
    // the new connection opens (not-submitted / read-only).
    assert!(
        ["refused", "not-submitted", "read-only"]
            .contains(&value["certainty"].as_str().unwrap_or_default()),
        "{call}: {value}"
    );
    assert_ne!(value["observation"], true, "{call} disclosed the original");
}

/// On the connection open at revocation the server may end the connection
/// first. That outcome must still never accept or disclose.
fn withheld(value: &Value, call: &str) {
    assert_ne!(value["accepted"], true, "{call}: {value}");
    assert_ne!(value["observation"], true, "{call} disclosed the original");
    assert!(
        ["authentication", "transport-uncertain"]
            .contains(&value["kind"].as_str().unwrap_or_default()),
        "{call}: {value}"
    );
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
    {
        let database = rusqlite::Connection::open_with_flags(
            &h.f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let record = |operation: &str| -> String {
            database
                .query_row(
                    "SELECT record_id FROM operations WHERE operation_id=?1 AND conversation_id=?2",
                    rusqlite::params![operation, cid],
                    |row| row.get(0),
                )
                .unwrap()
        };
        // The SDK and the server name the same committed admission and
        // decision records.
        assert_eq!(solo["record_id"], record("browser-solo").as_str());
        assert_eq!(r["allowed"]["read_record"], record("browser-read").as_str());
        assert_eq!(
            r["allowed"]["close_record"],
            record("browser-close").as_str()
        );
        let epoch = |participant: &str| -> u64 {
            database
                .query_row(
                    "SELECT membership_epoch FROM participants WHERE participant_id=?1",
                    [participant],
                    |row| row.get(0),
                )
                .unwrap()
        };
        assert_eq!(
            solo["issuer_epoch"],
            epoch(solo["issuer_participant"].as_str().unwrap())
        );
        assert_eq!(
            r["allowed"]["read_epoch"],
            epoch(solo["target"].as_str().unwrap())
        );
        let count = |sql: &str| -> u64 {
            database
                .query_row(sql, rusqlite::params![cid], |row| row.get(0))
                .unwrap()
        };
        // Each revoked replay created nothing.
        assert_eq!(
            count("SELECT COUNT(*) FROM operations WHERE conversation_id=?1 AND operation_id IN ('browser-read','browser-close')"),
            2
        );
    }
    assert_eq!(r["allowed"]["history"], json!(["browser-message"]));
    assert_eq!(r["allowed"]["read_message"], "browser-message");
    assert_eq!(r["allowed"]["read_participant"], solo["target"]);
    assert_eq!(r["allowed"]["closed_id"], cid);
    for call in [
        "history",
        "read_replay",
        "close_replay",
        "read_restore",
        "close_restore",
    ] {
        withheld(&r["revoked"][call], &format!("browser open {call}"));
    }
    let fresh = r["fresh"].as_object().unwrap();
    assert!(!fresh.is_empty());
    for (call, value) in fresh {
        refused(value, &format!("browser fresh {call}"));
    }
    drop(chrome);
    page.stop.cancel();
    page.task.await.unwrap();
    h.f.server.shutdown().await.unwrap();
}
