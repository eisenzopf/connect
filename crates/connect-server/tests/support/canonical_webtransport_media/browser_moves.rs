//! The scene of the release gate with real browser SDK owners: one person is
//! in a call of four and in a call of two, moves with both at once to another
//! device, and then back to the first. The page runs the gate's own programme.
use super::*;
use chrono::Datelike;
use sha2::{Digest, Sha256};

/// What the page needs to act as one device.
fn actor(f: &Fixture, c: &CanonicalClientConfig, endpoint: &str) -> Value {
    let bytes = |path: &Path| URL_SAFE_NO_PAD.encode(std::fs::read(path).unwrap());
    json!({
        "identityId":c.identity_id,"credential":c.credential,"endpointId":endpoint,
        "device":{"id":c.device_id,"kind":c.device_kind,"platform":c.device_platform},
        "signing":{"keyId":c.signing_key_id,"algorithm":c.signing_algorithm,
            "private":bytes(&c.signing_private_key)},
        "server":{"keyId":c.server_key_id,"algorithm":c.server_algorithm,
            "publicRaw":bytes(&f.client.server_public_key),
            "notBefore":c.server_key_not_before.timestamp(),
            "expiresAt":c.server_key_expires_at.timestamp()},
    })
}

/// Restart the server for a page at `origin`, with a certificate as young as
/// a browser asks for when the page pins it.
async fn for_page(f: Fixture, origin: &str) -> (Fixture, String) {
    let Fixture {
        temp,
        mut config,
        server,
        mut client,
        peer,
        admin,
        key_revision,
    } = f;
    server.shutdown().await.unwrap();
    let today = chrono::Utc::now().date_naive();
    let day = |days| {
        let day = today + chrono::Duration::days(days);
        rcgen::date_time_ymd(day.year(), day.month() as u8, day.day() as u8)
    };
    let names = vec!["localhost".into(), "127.0.0.1".into()];
    let mut params = rcgen::CertificateParams::new(names).unwrap();
    (params.not_before, params.not_after) = (day(-1), day(7));
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let certificate = params.self_signed(&key).unwrap();
    std::fs::write(&config.certificate, certificate.der()).unwrap();
    std::fs::write(&config.private_key, key.serialize_der()).unwrap();
    config.webtransport.as_mut().unwrap().allowed_origins = vec![origin.into()];
    let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
    client.endpoint = server.address;
    let f = Fixture {
        temp,
        config,
        server,
        client,
        peer,
        admin,
        key_revision,
    };
    (f, URL_SAFE_NO_PAD.encode(Sha256::digest(certificate.der())))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "installed Chromium and Playwright, and a built sdk/typescript/dist"]
async fn a_browser_person_in_two_calls_moves_with_both_to_one_device_and_back() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .with_writer(std::io::stderr)
        .try_init();
    let page = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = page.local_addr().unwrap().port();
    let origin = format!("http://127.0.0.1:{port}");
    let f = fixture_for("EdDSA", true, 24).await;
    let (f, certificate) = for_page(f, &origin).await;
    let mut identities = vec![f.client.identity_id.clone(), f.peer.identity_id.clone()];
    for name in ["browser-three", "browser-four"] {
        identities.push(f.server.store.create_identity(name).unwrap().id);
    }
    let mut actors = serde_json::Map::new();
    let names = [
        ("participant-1", 0),
        ("participant-2", 1),
        ("participant-3", 2),
        ("participant-4", 3),
        ("replacement-1", 0),
        ("controller-1", 0),
        ("controller-2", 0),
    ];
    for (index, (name, identity)) in names.into_iter().enumerate() {
        let (config, endpoint) = ring::device(&f, &identities[identity], name, index);
        actors.insert(name.into(), actor(&f, &config, &endpoint));
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let input = json!({"root":root.canonicalize().unwrap(),"origin":origin,"actors":actors,
        "endpoint":f.server.webtransport_url,"certificateSha256":certificate});
    let path = f.temp.path().join("browser-moves.json");
    init::private_write(&path, &serde_json::to_vec(&input).unwrap()).unwrap();
    drop(page);
    let driver =
        root.join("crates/connect-server/tests/fixtures/gate6-webtransport-browser/run-moves.mjs");
    let run = tokio::process::Command::new("node")
        .arg(driver)
        .arg(&path)
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true)
        .output();
    let run = tokio::time::timeout(Duration::from_secs(150), run).await;
    let run = run.expect("the page never ended").unwrap();
    let report: Value = serde_json::from_slice(&run.stdout).expect("the page's report");
    eprintln!("CONTRACT-OBSERVATION {report:#}");
    assert!(run.status.success());
    assert_eq!(report["moves"].as_array().unwrap().len(), 4, "{report}");
    assert_eq!(report["failures"], json!([]));
    f.server.shutdown().await.unwrap();
}
