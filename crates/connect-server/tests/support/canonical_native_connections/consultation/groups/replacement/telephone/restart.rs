//! Actual configured restart retains facts, fences old media and never redials.
use super::*;

/// The saved steps of the move: the request, the one call, and whatever
/// followed. A restart may add an end to them. It never changes or repeats one.
fn steps(c: &rusqlite::Connection, operation: &str) -> Vec<Value> {
    movement(c, operation)
}
fn calls(steps: &[Value]) -> usize {
    steps.iter().filter(|s| s.get("Dial").is_some()).count()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_restart_private_duplex_keeps_known_captures_unknown_root_and_refuses_late_old_events(
) {
    telephone_case(Stop::PrivateRestart, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_restart_completed_move_preserves_receipt_without_live_claim_or_redial(
) {
    telephone_case(Stop::CommittedRestart, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_restart_private_owner_drop_preserves_captures_and_refuses_old_io() {
    telephone_case(Stop::PrivateDrop, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_restart_completed_owner_drop_fences_ready_claim_under_successor_epoch(
) {
    telephone_case(Stop::CommittedDrop, true).await;
}

pub(super) async fn without_redial(
    f: Fixture,
    command: TransitionCommand,
    token: &str,
    peer: &PeerSip,
    bind: std::net::SocketAddr,
    before: OperationRecord,
    payload: Option<u8>,
    abrupt: bool,
) {
    let old_epoch = f.server.store.runtime_epoch().to_owned();
    let mut config = canonical_http_config(&f);
    config.credential = token.into();
    let database = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let frozen = steps(&database, &command.operation_id);
    assert_eq!(calls(&frozen), 1, "one saved call before the restart");
    let completed = before.state == OperationState::Completed;
    assert_eq!(peer.unique(), 1);
    if abrupt {
        drop(f.server);
    } else {
        f.server.shutdown().await.unwrap();
    }
    until(|| {
        let methods = peer.methods.lock().unwrap();
        methods.contains(&if payload.is_some() {
            Method::Bye
        } else {
            Method::Cancel
        }) && methods.contains(&Method::Ack)
    })
    .await;
    until(|| {
        let udp = std::net::UdpSocket::bind(bind);
        let tcp = std::net::TcpListener::bind(bind);
        udp.is_ok() && tcp.is_ok()
    })
    .await;
    assert_sip_listener_released(bind);
    let restarted = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    assert_ne!(old_epoch, restarted.store.runtime_epoch());
    config.endpoint = restarted.http_address.unwrap();
    let mut client = CanonicalHttpClient::open(config).await.unwrap();
    let scope = CommandScope {
        conversation_id: Some(command.conversation_id.clone()),
        session_id: Some(command.session_id.clone()),
        connection_id: command.connection_id.clone(),
        ..Default::default()
    };
    let current = client
        .operation_get(&command.operation_id, scope.clone())
        .await
        .unwrap();
    // A finished move stays finished. One that the stop interrupted has
    // ended without a result: failed where the server itself ended the call,
    // unknown where it could not tell. It is never completed afterwards.
    if completed {
        assert_eq!(
            current.state,
            rvoip_uctp::v2::payloads::OperationState::Completed
        );
    } else {
        assert!(
            matches!(
                current.state,
                rvoip_uctp::v2::payloads::OperationState::Failed
                    | rvoip_uctp::v2::payloads::OperationState::Unknown
            ),
            "{}",
            serde_json::to_value(&current).unwrap()
        );
    }
    let expected = current.state;
    assert_eq!(
        current.record_id.as_ref().unwrap().as_str(),
        before.record_id
    );
    if completed {
        assert_eq!(current.result, before.result);
    } else {
        assert!(current.result.is_none());
    }
    let raw = peer.calls.lock().unwrap().len();
    let replay = client.transition(command.clone()).await.unwrap();
    assert_eq!(replay.state, expected);
    assert_eq!(replay.result, current.result);
    // Deliver genuine late old-dialog INFO and old RTP to the restarted host.
    // They cannot become new attributed confirmation or revive its old route.
    if let Some(payload) = payload {
        let _ = sip_audio(peer, payload, Duration::from_millis(100)).await;
        for digit in ["5", "5", "#"] {
            peer.digit(digit).await;
        }
        let (_, marked) = tokio::join!(
            peer.rtp(payload),
            sip_audio(peer, payload, Duration::from_millis(900))
        );
        assert_eq!(marked, 0, "old telephone media resumed after restart");
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    let again = client
        .operation_get(&command.operation_id, scope)
        .await
        .unwrap();
    assert_eq!(again.state, expected);
    assert_eq!(again.revision, current.revision);
    assert_eq!(again.result, current.result);
    assert_eq!(
        peer.calls.lock().unwrap().len(),
        raw,
        "restart/replay redialed a retained callback"
    );
    let after = steps(&database, &command.operation_id);
    assert_eq!(calls(&after), 1, "the restart saved another call");
    assert!(
        after.len() >= frozen.len() && after[..frozen.len()] == frozen[..],
        "the restart changed a saved step: {frozen:?} then {after:?}"
    );
    let runtime = restarted.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(runtime.connections, 0);
    assert_eq!(runtime.replacement_preparations, 0);
    assert_eq!(runtime.media_readers, 0);
    restarted.shutdown().await.unwrap();
    assert_sip_listener_released(bind);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_lost_command_reply_recovers_same_attempt_and_never_redials_unknown_submission(
) {
    telephone_case(Stop::LostReply, true).await;
}

pub(super) async fn submit_without_read(
    f: &Fixture,
    token: &str,
    command: &TransitionCommand,
) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt;
    let value = json!({"v":2,"type":"connection.replace","id":format!("env_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),
        "cid":command.conversation_id,"sid":command.session_id,"connid":command.connection_id,"operation_id":command.operation_id,"expected_revision":command.expected_revision,
        "payload":serde_json::to_value(&command.intent).unwrap().as_object().unwrap().iter().filter(|(k,v)|k.as_str()!="type" && !v.is_null()).map(|(k,v)|(k.clone(),v.clone())).collect::<serde_json::Map<_,_>>()});
    Envelope::from_value(value.clone()).unwrap();
    let body = serde_json::to_vec(&value).unwrap();
    let address = f.server.http_address.unwrap();
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let header=format!("POST /v2/commands HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len());
    socket.write_all(header.as_bytes()).await.unwrap();
    socket.write_all(&body).await.unwrap();
    socket
}
