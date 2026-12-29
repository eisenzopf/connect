//! Actual SIP source outside an active native private pair, including a public
//! Device of the private consultant's same logical Participant.
use super::*;
use rvoip_uctp::v2::{payloads::OperationState, Envelope, Scope as WireScope};
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_received_respects_private_physical_audience_and_return_does_not_replay(
) {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("received-private"),
        )
        .await;
    }
}
pub(in super::super) fn signal_scope() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "dtmf.send".into(),
        "dtmf.receive".into(),
        "operation.get".into(),
    ]);
    scope
}
pub(super) async fn signal(client: &mut CanonicalClient) -> Option<Envelope> {
    for _ in 0..256 {
        let Ok(frame) = client.receive().await else {
            return None;
        };
        if frame.kind() == "dtmf.received" {
            return Some(frame);
        }
    }
    panic!("private received signal missing behind lifecycle frames")
}
/// The key presses that reached this device up to now. It asks a question of
/// its own and reads up to the answer: a read that is given up would close
/// the device's connection.
async fn signals_so_far(peer: &mut Peer, cid: &str) -> Vec<Envelope> {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        ..Default::default()
    };
    let question = json!({"operation_id": format!("offer-{}", peer.id)});
    let question = peer
        .client
        .send_value("operation.get", question, scope)
        .await
        .unwrap();
    let mut signals = Vec::new();
    loop {
        let frame = peer.client.receive().await.unwrap();
        if frame.scope(WireScope::Reply) == Some(question.as_str()) {
            return signals;
        }
        if frame.kind() == "dtmf.received" {
            signals.push(frame);
        }
    }
}
/// The phone presses one key before anything private begins, and the two
/// people in the public call get it. The server may drop a key that arrives
/// while it is busy or while somebody joins (docs/developer/received-dtmf.md),
/// and a dropped key reaches nobody. So the phone presses again, a bounded
/// number of times, while NOBODY has it. A key that reaches only one of the
/// two, or anybody else, is a failure.
async fn baseline_press(peer: &PeerSip, peers: &mut [Peer], cid: &str) -> (Envelope, Envelope) {
    const PRESSES: usize = 5;
    for press in 1..=PRESSES {
        send_info(peer).await;
        // A key that is not dropped is delivered within the server's own
        // bound of two seconds.
        for _ in 0..6 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let mut primary = signals_so_far(&mut peers[0], cid).await;
            let remote = signals_so_far(&mut peers[1], cid).await;
            let mut public = signals_so_far(&mut peers[3], cid).await;
            assert!(remote.is_empty(), "press {press}: the phone's own person");
            let waiting = signals_so_far(&mut peers[2], cid).await;
            assert!(
                waiting.is_empty(),
                "press {press}: the device not yet in the call"
            );
            match (primary.len(), public.len()) {
                (0, 0) => {}
                (1, 1) => {
                    println!("baseline key reached both people at press {press} of {PRESSES}");
                    return (primary.remove(0), public.remove(0));
                }
                reached => {
                    // One of the two may only be later than the other.
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    primary.extend(signals_so_far(&mut peers[0], cid).await);
                    public.extend(signals_so_far(&mut peers[3], cid).await);
                    assert_eq!(
                        (primary.len(), public.len()),
                        (1, 1),
                        "press {press} reached {reached:?} at first"
                    );
                    println!("baseline key reached both people at press {press} of {PRESSES}");
                    return (primary.remove(0), public.remove(0));
                }
            }
        }
        println!("baseline key press {press} of {PRESSES} reached nobody");
    }
    panic!("no baseline key press reached anybody");
}
pub(super) async fn settled(http: &mut CanonicalHttpClient, operation: &str, cid: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        let row = http
            .operation_get(
                operation,
                CommandScope {
                    conversation_id: Some(cid.into()),
                    session_id: Some("native-session".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        if matches!(
            row.state,
            OperationState::Completed
                | OperationState::Failed
                | OperationState::Cancelled
                | OperationState::Unknown
        ) {
            return serde_json::to_value(row).unwrap();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "received private source did not settle: {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
pub(super) fn summary(row: &Value) -> &Value {
    if row["result"].is_null() {
        &row["problem"]["signal"]
    } else {
        &row["result"]
    }
}
pub(in super::super) async fn exercise(
    f: Fixture,
    admission: &super::super::journal::Admission,
    peer: PeerSip,
    native: [Peer; 1],
    mut candidate: Peer,
    cid: &str,
    algorithm: &str,
) {
    let mut peers = Vec::from(native);
    let remote = enroll(
        &f,
        &mut peers[0].client,
        cid,
        "received-private-remote",
        151,
        true,
    )
    .await;
    // Not a public Connection name: only the private leg gives it one.
    candidate.id = "closed-physical-152".into();
    let public_config = party_with_scope(
        &f,
        &candidate.identity,
        153,
        vec!["audio".into()],
        signal_scope(),
    );
    let mut public = CanonicalClient::open(public_config.clone()).await.unwrap();
    let public_answer = negotiate_named(
        &mut public,
        cid,
        "received-public-offer",
        "received-public-sibling",
        "received-public-audio",
    )
    .await;
    wait_native_operation(&f, &public_config.credential, cid, "received-public-offer").await;
    stream_control(
        &mut public,
        cid,
        "received-public-sibling",
        "received-public-select",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"telephone-audio"}]}),
    )
    .await;
    peers.push(remote);
    peers.push(candidate);
    peers.push(Peer {
        client: public,
        config: Some(public_config),
        identity: peers[2].identity.clone(),
        participant: peers[2].participant.clone(),
        id: "received-public-sibling".into(),
        handle: handle(&public_answer),
        clock: tokio::time::Instant::now(),
        sequence: 0,
        live: true,
    });
    // Consultation planning requires observed live media incarnations for the
    // retained peer and existing outside peers, beyond negotiation metadata.
    probe(&mut peers, 1, &[], "received-public-retained-ready").await;
    probe(&mut peers, 3, &[], "received-public-sibling-ready").await;
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let key = f
        .server
        .store
        .issue(
            &f.peer.identity_id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut cfg = canonical_http_config(&f);
    cfg.credential = key.token;
    let mut http = CanonicalHttpClient::open(cfg).await.unwrap();
    let (baseline_primary, baseline_public) = baseline_press(&peer, &mut peers, cid).await;
    assert_eq!(
        baseline_primary.scope(WireScope::Operation),
        baseline_public.scope(WireScope::Operation)
    );
    let baseline = settled(
        &mut http,
        baseline_primary.scope(WireScope::Operation).unwrap(),
        cid,
    )
    .await;
    assert_eq!(baseline["state"], "completed");
    assert_eq!(
        summary(&baseline)["recipients"].as_array().unwrap().len(),
        2
    );
    let group = begin(&f, &mut peers, cid, "received-native-private", 0, 1, 2).await;
    // Prove both actual private endpoints and their strict native audio boundary
    // before observing SIP input; no fabricated active private registration.
    probe(&mut peers, 0, &[2], "received-private-primary").await;
    probe(&mut peers, 2, &[0], "received-private-candidate").await;
    let selected: String = live_row(
        &f,
        "SELECT selection_json FROM issued_native_consultations WHERE operation_record_id=?1",
        [&group.record],
        |r| r.get(0),
    );
    let selected: Value = serde_json::from_str(&selected).unwrap();
    let own = selected["private"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["connection_id"] == peers[2].id)
        .unwrap();
    let same_participant = own["participant_id"].as_str().unwrap().to_owned();
    let same_identity: String = live_row(
        &f,
        "SELECT identity_id FROM participants WHERE participant_id=?1",
        [&same_participant],
        |r| r.get(0),
    );
    assert_eq!(same_participant, peers[3].participant);
    assert_eq!(same_identity, peers[3].identity);
    let primary_id = peers[0].id.clone();
    let remote_id = peers[1].id.clone();
    let candidate_id = peers[2].id.clone();
    let public_id = peers[3].id.clone();
    let (packet, address) = send_info(&peer).await;
    let (primary, others) = peers.split_at_mut(1);
    let (_, candidate_public) = others.split_at_mut(1);
    let (candidate, public) = candidate_public.split_at_mut(1);
    let mut private_primary = Box::pin(signal(&mut primary[0].client));
    let mut private_candidate = Box::pin(signal(&mut candidate[0].client));
    let public_frame = tokio::time::timeout(Duration::from_secs(5), signal(&mut public[0].client))
        .await
        .unwrap()
        .unwrap();
    let private_operation = public_frame.scope(WireScope::Operation).unwrap().to_owned();
    let private_status = settled(&mut http, &private_operation, cid).await;
    assert_eq!(private_status["state"], "completed");
    let recipients = summary(&private_status)["recipients"].as_array().unwrap();
    assert_eq!(
        recipients.len(),
        1,
        "unexpected physical recipients: {private_status}"
    );
    // Both private physical slots are refused before recipient freeze. A
    // public sibling of the candidate keeps only its own public authority.
    assert!(!recipients
        .iter()
        .any(|r| r["connection_id"] == candidate_id || r["connection_id"] == primary_id));
    let recipient = recipients
        .iter()
        .find(|r| r["connection_id"] == public_id)
        .unwrap();
    assert_eq!(recipient["disposition"], "local_submitted");
    assert_eq!(recipient["frame_id"], public_frame.id());
    assert!(
        tokio::time::timeout(Duration::from_millis(200), private_primary.as_mut())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), private_candidate.as_mut())
            .await
            .is_err()
    );
    let mut public_next = Box::pin(signal(&mut public[0].client));
    let mut cfg = canonical_http_config(&f);
    cfg.credential = group.key.token.clone();
    let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
    let command = TransitionCommand {
        operation_id: "return-received-native-private".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(primary_id.clone()),
        expected_revision: revision(&f),
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: group.record.clone(),
            retained_connid: remote_id,
        },
        payload_extensions: Default::default(),
    };
    controller.transition(command.clone()).await.unwrap();
    let returned = wait_state(&f, &group.key.id, &command.operation_id, true).await;
    assert_eq!(
        returned.result.as_ref().unwrap()["retired_connection_ids"],
        json!([candidate_id])
    );
    assert_eq!(returned.result.as_ref().unwrap()["remote_continuing"], true);
    assert_eq!(returned.effects.len(), 1);
    assert_eq!(returned.effects[0].attempt, 1);
    assert_eq!(
        controller.transition(command).await.unwrap().result,
        returned.result
    );
    peer.socket
        .send_to(packet.as_bytes(), address)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), private_primary.as_mut())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), public_next.as_mut())
            .await
            .is_err()
    );
    send_rfc(&peer).await;
    let (recovered_primary, recovered_public) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(5), private_primary.as_mut()),
        tokio::time::timeout(Duration::from_secs(5), public_next.as_mut())
    );
    let recovered_primary = recovered_primary.unwrap().unwrap();
    let recovered_public = recovered_public.unwrap().unwrap();
    drop(private_primary);
    drop(public_next);
    assert_eq!(
        recovered_primary.scope(WireScope::Operation),
        recovered_public.scope(WireScope::Operation)
    );
    assert_ne!(
        recovered_primary.scope(WireScope::Operation),
        Some(private_operation.as_str())
    );
    let recovered = settled(
        &mut http,
        recovered_primary.scope(WireScope::Operation).unwrap(),
        cid,
    )
    .await;
    assert_eq!(recovered["state"], "completed");
    assert_eq!(
        summary(&recovered)["recipients"].as_array().unwrap().len(),
        2
    );
    // Logical retirement may leave the physical control peer open. Check its
    // pending reader for any leaked signal through return/recovery, then end
    // that reader only after the private Connection is durably retired.
    assert!(!matches!(
        tokio::time::timeout(Duration::from_millis(200), private_candidate.as_mut()).await,
        Ok(Some(_))
    ));
    drop(private_candidate);
    assert_eq!(
        settled(&mut http, &private_operation, cid).await,
        private_status
    );
    assert_eq!(
        db.query_row(
            signal_evidence!("SELECT count(*) FROM received_signals"),
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        3
    );
    assert_eq!(peer.unique(), 1);
    if let Some(path) = std::env::var_os("CONNECT_RECEIVED_DTMF_PRIVATE_OBSERVATIONS") {
        use std::io::Write;
        let path = std::path::PathBuf::from(path);
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".local/gate-6");
        assert!(path.is_absolute() && path.starts_with(root));
        let mut bytes=serde_json::to_vec(&json!({"algorithm":algorithm,"baseline":baseline,"baseline_frames":[baseline_primary.original(),baseline_public.original()],"private":private_status,"private_frame":public_frame.original(),"recovered":recovered,"recovered_frames":[recovered_primary.original(),recovered_public.original()],"private_primary":primary_id,"private_candidate":candidate_id,"public_sibling":public_id,"same_participant":same_participant,"calls":peer.unique()})).unwrap();
        bytes.push(b'\n');
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
    for p in &mut peers {
        p.client.close();
    }
    f.server.shutdown().await.unwrap();
    assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
    assert!(admission.read(&db).unwrap().retired);
}
