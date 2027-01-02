//! Wave 3 in the browser: the transports a deployment offers, and a Session's record.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_discovery_function_matches_http() {
    let stage = Stage::start().await;
    stage
        .group("discovery", &["Client.discoverTransports"], &[], json!({}))
        .await;
    stage.close().await;
}

/// A real ended Session with its record: a voice invitation that its own
/// caller cancels. Made with a sign-in of the owner that has the rights of
/// collaboration, over the server's plain HTTP listener.
async fn recorded(stage: &Stage, word: &str) -> (String, String, String) {
    use connect_client::{application::ApplicationClientConfig, canonical::CanonicalHttpClient};
    use connect_protocol::{
        session_control::{Action, Request},
        session_decisions::{Decision, Request as DecisionRequest},
    };
    let f = &stage.h.f;
    let issued = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            Scope::collaboration(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    let mut client = CanonicalHttpClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: issued.token,
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(4),
        timeout_ms: 8000,
    })
    .await
    .unwrap();
    let mut create = connect_client::conversations::CreateRequest::persistent(vec![f
        .peer
        .identity_id
        .clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation(&format!("record-room-{word}"), create)
        .await
        .unwrap();
    let participant = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let (own, peer) = (
        participant(&f.client.identity_id),
        participant(&f.peer.identity_id),
    );
    let sid = format!("record-session-{word}");
    client
        .session_command(Request {
            operation_id: format!("record-invite-{word}"),
            conversation_id: room.id.clone(),
            session_id: sid.clone(),
            by_participant: Some(own.clone()),
            expected_revision: None,
            action: Action::Invite {
                participants: vec![peer],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["opus"]}),
            },
        })
        .await
        .unwrap();
    client
        .decide_session_invitation(DecisionRequest {
            operation_id: format!("record-cancel-{word}"),
            conversation_id: room.id.clone(),
            session_id: sid.clone(),
            decision: Decision::Cancel,
            by_participant: Some(own),
            expected_revision: None,
            reason_code: 487,
            reason: "metadata only".into(),
        })
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let uuid = loop {
        let page = client
            .conversation_records(
                &room.id,
                rvoip_uctp::v2::payloads::ConversationGet {
                    page: None,
                    limit: Some(100),
                },
            )
            .await
            .unwrap();
        if let Some(connect_protocol::events::RecordAvailability::Ready { uuid, .. }) =
            page.records.into_iter().find(|r| r.session_id() == sid)
        {
            break uuid;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the record was ready in time"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    (room.id, sid, uuid)
}

/// Make the record larger than the server delivers in an answer (128 KiB),
/// as the other record tests do: a padding field in its metadata, written
/// through the Store's own record change.
fn enlarge(stage: &Stage, cid: &str, sid: &str) {
    use connect_store::records::{RecordBytes, RecordMutationKind, RecordScope};
    let store = &stage.h.f.server.store;
    let handle = store
        .list_records("tnt_default", cid, Some(sid))
        .unwrap()
        .pop()
        .unwrap();
    store
        .mutate_record(
            &RecordScope {
                tenant_id: "tnt_default".into(),
                conversation_id: cid.into(),
                session_id: sid.into(),
            },
            "browser-parity-fixture",
            RecordMutationKind::Redact,
            "browser-parity-fixture-v1",
            &handle,
            |bytes| {
                let mut body: Value = serde_json::from_slice(&bytes.body).unwrap();
                body["analysis"][0]["body"]["transport_fixture_padding"] =
                    json!("p".repeat(256 * 1024));
                Ok(Some(RecordBytes {
                    uuid: bytes.uuid.clone(),
                    body: serde_json::to_vec(&body).unwrap(),
                    manifest: bytes.manifest.clone(),
                }))
            },
        )
        .unwrap();
}

/// A server whose record address is on: it starts only on a self-signed
/// certificate in DER form (transports/record_https.rs), so this run's
/// server gets one for all its listeners.
async fn record_stage() -> Stage {
    Stage::start_on(Some(Box::new(|s| {
        Box::pin(async move {
            use chrono::Datelike;
            let mut own =
                rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()])
                    .unwrap();
            own.distinguished_name
                .push(rcgen::DnType::CommonName, "SDK parity record fixture");
            let today = chrono::Utc::now().date_naive();
            let (before, after) = (
                today - chrono::Duration::days(1),
                today + chrono::Duration::days(7),
            );
            own.not_before =
                rcgen::date_time_ymd(before.year(), before.month() as u8, before.day() as u8);
            own.not_after =
                rcgen::date_time_ymd(after.year(), after.month() as u8, after.day() as u8);
            let pair = rcgen::KeyPair::generate().unwrap();
            let certificate = own.self_signed(&pair).unwrap();
            std::fs::write(&s.config.certificate, certificate.der()).unwrap();
            std::fs::write(&s.config.private_key, pair.serialize_pem()).unwrap();
            s.config.record_https = Some(connect_server::canonical::RecordHttpsConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                server_name: "localhost".into(),
                capacity: 8,
                ttl_seconds: 60,
            });
        })
    })))
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_recording_fetch_matches_http_and_the_record_address_refuses_a_page() {
    let mut stage = record_stage().await;
    let listener = stage.h.f.server.record_https_address.unwrap();
    let download = reqwest::Client::builder()
        .tls_built_in_root_certs(false)
        .add_root_certificate(
            reqwest::Certificate::from_der(
                &std::fs::read(&stage.h.f.config.certificate).unwrap(),
            )
            .unwrap(),
        )
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .http1_only()
        .resolve("localhost", listener)
        .build()
        .unwrap();
    for transport in TRANSPORTS {
        let (cid, sid, uuid) = recorded(&stage, transport).await;
        let mut page = stage.page(
            "records",
            transport,
            &["record_get"],
            json!({"control": ["record_get"], "cid": cid, "sid": sid, "uuid": uuid}),
        );
        // The page has read the small record; now it is made too large for an answer.
        let (line, answer) = stage.line_of(&mut page).await;
        assert_eq!(line["step"], "enlarge");
        enlarge(&stage, &cid, &sid);
        answer.send(json!({})).unwrap();
        // The page hands over the reference the server gave over plain HTTP
        // and its own application sign-in: what the record address answers a
        // page is asked here, because the page itself cannot read an answer
        // that carries no CORS headers.
        let (line, answer) = stage.line_of(&mut page).await;
        assert_eq!(line["step"], "record address");
        let url = line["url"].as_str().unwrap();
        assert!(url.starts_with(&format!("https://localhost:{}/", listener.port())));
        let response = download
            .get(url)
            .bearer_auth(line["credential"].as_str().unwrap())
            .header("Origin", line["origin"].as_str().unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
        assert!(
            !response
                .headers()
                .keys()
                .any(|name| name.as_str().starts_with("access-control-")),
            "the record address sends no CORS headers"
        );
        // The same address answers a sign-in that is not a page's.
        let native = stage
            .h
            .f
            .server
            .store
            .issue(
                &stage.h.f.client.identity_id,
                Scope::collaboration(vec!["*".into()]),
                chrono::Utc::now().timestamp() + 60,
            )
            .unwrap();
        assert_eq!(
            download
                .get(url)
                .bearer_auth(native.token)
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        answer.send(json!({"status": 401, "cors": false})).unwrap();
        let result = page.finish().await;
        assert_eq!(result["transport"], transport);
        assert_eq!(
            result["proven"],
            json!([
                "Session.recordings.fetch",
                "Session.recordings.fetch (a delivery by reference is refused as unsupported)",
                "Client.records.download (not offered: the record address answers a page's sign-in 401 without CORS headers)"
            ])
        );
    }
    stage.close().await;
}
