//! A real answer and callback stay unconfirmed until the child is killed.
use super::*;
const CONNECTION: &str = "crash-answer-connection";
const OPERATION: &str = "crash-answer-offer";

fn scope(cid: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(CONNECTION.into()),
        operation_id: Some(OPERATION.into()),
        expected_revision: Some(0),
    }
}

pub(super) async fn child(root: &Path, algorithm: &str) {
    let mut f = Fixture::with_native_dtmf_scope(algorithm, 12).await;
    assert!(f.config.database.starts_with(root));
    f.server.store.configure_session_reconnect_grace(1).unwrap();
    f.config.session_reconnect_grace_seconds = 1;
    ready_endpoint(&f).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = session(&f, &mut client).await;
    let offer = json!({"substrate":"quic","capabilities":{
        "audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],
        "max_streams_per_connection":8,"identity_assurance_offered":"identified"},
        "streams_offered":[{"id":"crash-answer-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    let request = client
        .send_value("connection.offer", offer.clone(), scope(&cid))
        .await
        .unwrap();
    let answer = client.receive_control().await.unwrap();
    assert_eq!(answer.kind(), "connection.answer");
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback = client.receive_control().await.unwrap();
    assert_eq!(callback.kind(), "connection.offer");
    // Deliberately do not answer the real callback. No confirmation, RTP or
    // protected Ready observation may be manufactured from this answer.
    let mut http =
        CanonicalHttpClient::open(connect_client::application::ApplicationClientConfig {
            endpoint: f.server.http_address.unwrap(),
            credential: f.client.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 5000,
        })
        .await
        .unwrap();
    // The offer is answered and nothing more: its operation is still being
    // prepared, the Session has not started, no connection is listed as
    // usable, and the server holds exactly this one physical connection.
    let before = http
        .operation_get(
            OPERATION,
            CommandScope {
                conversation_id: Some(cid.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        before.state,
        rvoip_uctp::v2::payloads::OperationState::Preparing
    );
    let page = http
        .conversation_snapshot(
            &cid,
            rvoip_uctp::v2::payloads::ConversationGet {
                page: None,
                limit: None,
            },
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    let session = page
        .items
        .iter()
        .find(|item| item["kind"] == "session" && item["data"]["id"] == "native-session")
        .unwrap();
    assert_eq!(session["data"]["state"], "accepted", "{session}");
    let listed: Vec<_> = page
        .items
        .iter()
        .filter(|item| item["kind"] == "connection")
        .collect();
    assert!(
        listed
            .iter()
            .all(|item| item["data"]["connection_id"] != CONNECTION
                || item["data"]["state"] == "preparing"),
        "{listed:?}"
    );
    let runtime = f.server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(runtime.connections, 1, "{runtime:?}");
    assert_eq!(runtime.media_datagrams_accepted, 0, "{runtime:?}");
    checkpoint(
        &f,
        root,
        &cid,
        Phase::Answered,
        vec![CONNECTION.into()],
        Some(offer),
    );
    std::future::pending::<()>().await;
    drop((client, f));
}

pub(super) async fn verify(
    server: &RunningCanonicalServer,
    client: &mut CanonicalClient,
    ready: &Ready,
) -> Value {
    let mut http =
        CanonicalHttpClient::open(connect_client::application::ApplicationClientConfig {
            endpoint: server.http_address.unwrap(),
            credential: ready.client.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 5000,
        })
        .await
        .unwrap();
    let old = http
        .operation_get(
            OPERATION,
            CommandScope {
                conversation_id: Some(ready.conversation.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // The kill proves no failure of an offer that was answered and not
    // confirmed, and `failed` needs a known failure (connect-operations.md,
    // "failed requires known failure"). So it reads `unknown`: never ready,
    // never completed, and not a failure nobody saw.
    assert_eq!(old.state, rvoip_uctp::v2::payloads::OperationState::Unknown);
    eprintln!(
        "after the restart the answered offer reads: {}",
        serde_json::to_string(&old).unwrap()
    );
    let replay = client
        .request_value(
            "connection.offer",
            ready.offer.clone().unwrap(),
            scope(&ready.conversation),
        )
        .await;
    let replay_disposition = match replay {
        Ok(batch) => {
            batch.ack().unwrap();
            assert!(batch.frames.iter().all(|f| !matches!(
                f.kind(),
                "connection.answer" | "connection.offer" | "connection.ready" | "stream.opened"
            )));
            "historical-outcome-only"
        }
        Err(ClientError::Application(_)) => "current-authority-refused",
        Err(error) => panic!("unexpected native replay failure: {error}"),
    };
    let after = http
        .operation_get(
            OPERATION,
            CommandScope {
                conversation_id: Some(ready.conversation.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // The same offer under the same operation name, sent again after the
    // restart, reads exactly as before: the same `unknown` of the same record.
    assert_eq!(
        after.state,
        rvoip_uctp::v2::payloads::OperationState::Unknown
    );
    assert_eq!(
        serde_json::to_value(&old).unwrap(),
        serde_json::to_value(&after).unwrap()
    );
    // The repeated offer made nothing: the Session is still not started and
    // the new server holds no connection for it.
    let page = http
        .conversation_snapshot(
            &ready.conversation,
            rvoip_uctp::v2::payloads::ConversationGet {
                page: None,
                limit: None,
            },
        )
        .await
        .unwrap();
    let session = page
        .items
        .iter()
        .find(|item| item["kind"] == "session" && item["data"]["id"] == "native-session")
        .unwrap();
    assert_eq!(session["data"]["state"], "accepted", "{session}");
    assert!(session["data"]["ended_reason"].is_null(), "{session}");
    assert!(!page.has_more);
    assert!(
        page.items.iter().all(|item| item["kind"] != "connection"),
        "the repeated offer listed a connection: {:?}",
        page.items
    );
    eprintln!("the repeated offer was answered: {replay_disposition}");
    let runtime = server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(runtime.connections, 0, "{runtime:?}");
    json!({"answered_before_confirmation":true,"ready_or_started_before_or_after":false,
        "original_operation_state":old.state,"replay_disposition":replay_disposition,
        "replay_preserved_original_record":true,"new_runtime_connections":runtime.connections})
}
