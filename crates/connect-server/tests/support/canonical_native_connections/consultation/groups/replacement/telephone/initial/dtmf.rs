//! Actual signed native ingress and real UDP INFO/RFC4733 on the owned call.
use super::*;
#[path = "dtmf/fanout.rs"]
pub(super) mod fanout;
#[path = "dtmf/stops.rs"]
mod stops;
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_to_initial_sip_maximum_rfc4733_sequence_keeps_exact_duration_and_all_terminal_packets(
) {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("rfc4733-maximum"),
        )
        .await;
    }
}
pub(super) use stops::media_returns;
pub(super) async fn signal_only(
    f: &Fixture,
    peer: &PeerSip,
    native: &mut [Peer],
    credential: &str,
) -> Vec<String> {
    stops::signal_only(f, peer, native, credential).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_to_initial_sip_info_uses_original_call_and_never_replays() {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("info"),
        )
        .await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_to_initial_sip_rfc4733_uses_actual_negotiated_event_profile() {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("rfc4733"),
        )
        .await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_to_initial_sip_info_failure_keeps_uncertainty_without_replay_and_preserves_call(
) {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("info-refusal"),
        )
        .await;
    }
}
pub(super) async fn exercise(
    f: &Fixture,
    peer: &PeerSip,
    client: &mut CanonicalClient,
    cid: &str,
    algorithm: &str,
    method: &str,
) {
    if matches!(method, "info-cancel" | "info-source-revoke") {
        stops::exercise(f, peer, client, cid, algorithm, method).await;
        return;
    }
    let refused = method == "missing-receive";
    let wire_method = if refused || method == "info-refusal" || method == "signal-only-info" {
        "info"
    } else if matches!(method, "signal-only-rfc4733" | "rfc4733-maximum") {
        "rfc4733"
    } else {
        method
    };
    let maximum = method == "rfc4733-maximum";
    let digits = if maximum { "12345" } else { "58#" };
    let duration = if maximum { 5944 } else { 100 };
    let operation = format!("native-sip-{method}");
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("initial-native".into()),
        operation_id: Some(operation.clone()),
        expected_revision: None,
    };
    let submitted_at = tokio::time::Instant::now();
    let accepted = client
        .send_native_dtmf(scope.clone(), digits, duration, wire_method)
        .await
        .unwrap();
    if refused {
        assert_eq!(
            accepted.state,
            rvoip_uctp::v2::payloads::OperationState::Failed
        );
        assert!(accepted.result.is_none());
        let db = rusqlite::Connection::open_with_flags(
            &f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(db.query_row(signal_evidence!("SELECT count(*) FROM sent_initial g JOIN signals o ON o.record_id=g.operation_record_id WHERE o.operation_id=?1"),[&operation],|r|r.get::<_,u64>(0)).unwrap(),0);
        assert_eq!(peer.info.lock().unwrap().len(), 0);
        assert_eq!(
            client
                .send_native_dtmf(scope, "58#", 100, wire_method)
                .await
                .unwrap()
                .state,
            accepted.state
        );
        assert_eq!(peer.unique(), 1);
        return;
    }
    if method == "info-refusal" {
        info_refusal(f, peer, client, cid, algorithm, scope, &operation).await;
        return;
    }
    assert!(matches!(
        accepted.state,
        rvoip_uctp::v2::payloads::OperationState::Preparing
            | rvoip_uctp::v2::payloads::OperationState::Completed
    ));
    let mut events = std::collections::BTreeMap::<u32, (u8, usize)>::new();
    if wire_method == "rfc4733" {
        let end = tokio::time::Instant::now() + Duration::from_secs(if maximum { 40 } else { 8 });
        let mut bytes = [0; 4096];
        while events.len() < digits.len() || events.values().any(|(_, n)| *n < 3) {
            let (n, from) = match tokio::time::timeout_at(end, peer.media.recv_from(&mut bytes))
                .await
            {
                Ok(result) => result.unwrap(),
                Err(error) => {
                    let record = client
                        .operation_get(
                            &operation,
                            CommandScope {
                                conversation_id: Some(cid.into()),
                                ..Default::default()
                            },
                        )
                        .await;
                    let db = rusqlite::Connection::open_with_flags(
                        &f.config.database,
                        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    )
                    .unwrap();
                    let timing:(i64,i64,i64)=db.query_row("SELECT o.created_at,o.expires_at,n.source_expires_at FROM operations o JOIN native_stream_operations n ON n.operation_record_id=o.record_id WHERE o.operation_id=?1",[&operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
                    panic!("RTP terminal timeout: {error:?}; observed ends={events:?}; timing={timing:?}; status={record:?}");
                }
            };
            assert_eq!(from.ip(), peer.address.ip());
            if n > 1 && (200..=211).contains(&bytes[1]) {
                continue;
            }
            let packet = rvoip_rtp_core::packet::RtpPacket::parse(&bytes[..n]).unwrap();
            if packet.header.payload_type != 101 {
                continue;
            }
            assert_eq!(packet.payload.len(), 4);
            if packet.payload[1] & 0x80 != 0 {
                assert_eq!(
                    u16::from_be_bytes([packet.payload[2], packet.payload[3]]),
                    (duration * 8) as u16
                );
                let entry = events
                    .entry(packet.header.timestamp)
                    .or_insert((packet.payload[0], 0));
                assert_eq!(entry.0, packet.payload[0]);
                entry.1 += 1;
            }
        }
        let actual = events
            .values()
            .map(|(event, _)| *event)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            actual,
            if maximum {
                std::collections::BTreeSet::from([1, 2, 3, 4, 5])
            } else {
                std::collections::BTreeSet::from([5, 8, 11])
            }
        );
        if maximum {
            assert!(
                submitted_at.elapsed() < Duration::from_secs(35),
                "exact 30-second sequence drifted: {:?}",
                submitted_at.elapsed()
            );
        }
    }
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    let completed = loop {
        let record = client
            .operation_get(
                &operation,
                CommandScope {
                    conversation_id: Some(cid.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        if record.state == rvoip_uctp::v2::payloads::OperationState::Completed {
            break record;
        }
        assert!(
            tokio::time::Instant::now() < end,
            "SIP DTMF failed: {record:?}"
        );
        assert!(
            matches!(
                record.state,
                rvoip_uctp::v2::payloads::OperationState::Preparing
            ),
            "SIP DTMF failed: {record:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let result = completed.result.as_ref().unwrap();
    assert_eq!(result["signal_source"], "uctp-native");
    assert_eq!(result["local_submission_only"], true);
    assert_eq!(result["recipients"].as_array().unwrap().len(), 1);
    assert_eq!(result["recipients"][0]["disposition"], "local_submitted");
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(db.query_row(signal_evidence!("SELECT count(*) FROM sent_initial g JOIN signals o ON o.record_id=g.operation_record_id WHERE o.operation_id=?1 AND g.attempted=1 AND g.disposition='local_submitted'"),[&operation],|r|r.get::<_,u64>(0)).unwrap(),1);
    let before = peer.info.lock().unwrap().len();
    if wire_method == "info" {
        let packets = peer.info.lock().unwrap().clone();
        let mut digits = Vec::new();
        let mut transactions = std::collections::BTreeMap::new();
        for raw in packets {
            let Message::Request(request) = parse_message(&raw).unwrap() else {
                panic!()
            };
            let sequence = request.raw_header_value(&HeaderName::CSeq).unwrap();
            let body = std::str::from_utf8(&request.body).unwrap();
            if let Some(old) = transactions.insert(sequence, body.to_owned()) {
                assert_eq!(old, body);
                continue;
            }
            let digit = body
                .lines()
                .find_map(|line| line.strip_prefix("Signal="))
                .unwrap();
            assert!(body.lines().any(|line| line == "Duration=100"));
            digits.push(digit.to_owned());
        }
        assert_eq!(digits, vec!["5", "8", "#"]);
    } else {
        assert_eq!(before, 0);
    }
    assert_eq!(
        client
            .send_native_dtmf(scope, digits, duration, wire_method)
            .await
            .unwrap()
            .result,
        completed.result
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(peer.info.lock().unwrap().len(), before);
    if wire_method == "rfc4733" {
        let end = tokio::time::Instant::now() + Duration::from_millis(200);
        let mut bytes = [0; 4096];
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(end, peer.media.recv_from(&mut bytes)).await
        {
            if n > 1 && (200..=211).contains(&bytes[1]) {
                continue;
            }
            let packet = rvoip_rtp_core::packet::RtpPacket::parse(&bytes[..n]).unwrap();
            assert_ne!(
                packet.header.payload_type, 101,
                "completed replay sent another telephone event"
            );
        }
    }
    if let Some(path) = std::env::var_os("CONNECT_SIP_DTMF_OBSERVATIONS") {
        use std::io::Write;
        let path = std::path::PathBuf::from(path);
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".local/gate-6");
        assert!(path.is_absolute() && path.starts_with(root));
        let mut bytes=serde_json::to_vec(&json!({"algorithm":algorithm,"method":wire_method,"profile":method,"digits":digits,"duration_ms":duration,"elapsed_ms":submitted_at.elapsed().as_millis(),"completed":completed,"sip_calls":peer.unique(),"info_packets":before,"rtp_events":events})).unwrap();
        bytes.push(b'\n');
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
}

async fn info_refusal(
    f: &Fixture,
    peer: &PeerSip,
    client: &mut CanonicalClient,
    cid: &str,
    algorithm: &str,
    scope: CommandScope,
    operation: &str,
) {
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    let stopped = loop {
        let record = client
            .operation_get(
                operation,
                CommandScope {
                    conversation_id: Some(cid.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        if record.state == rvoip_uctp::v2::payloads::OperationState::Unknown {
            break record;
        }
        assert_eq!(
            record.state,
            rvoip_uctp::v2::payloads::OperationState::Preparing,
            "unexpected INFO refusal outcome: {record:?}"
        );
        assert!(
            tokio::time::Instant::now() < end,
            "INFO refusal never stopped"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let signal = &stopped.problem.as_ref().unwrap()["signal"];
    assert_eq!(signal["local_work_complete"], true);
    assert_eq!(signal["local_submission_only"], true);
    assert_eq!(signal["signal_source"], "uctp-native");
    let recipients = signal["recipients"].as_array().unwrap();
    assert_eq!(recipients.len(), 1);
    assert_eq!(recipients[0]["disposition"], "outcome_unknown");
    let packets = peer.info.lock().unwrap().clone();
    assert_eq!(
        packets.len(),
        1,
        "INFO refusal must stop the original suffix"
    );
    let Message::Request(request) = parse_message(&packets[0]).unwrap() else {
        panic!()
    };
    assert_eq!(
        std::str::from_utf8(&request.body).unwrap(),
        "Signal=5\r\nDuration=100\r\n"
    );
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(db.query_row(signal_evidence!("SELECT count(*) FROM sent_initial g JOIN signals o ON o.record_id=g.operation_record_id WHERE o.operation_id=?1 AND g.attempted=1 AND g.disposition='outcome_unknown'"),[operation],|r|r.get::<_,u64>(0)).unwrap(),1);
    let replay = client
        .send_native_dtmf(scope, "58#", 100, "info")
        .await
        .unwrap();
    assert_eq!(replay.state, stopped.state);
    assert_eq!(replay.problem, stopped.problem);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(peer.info.lock().unwrap().len(), 1);
    assert_eq!(peer.unique(), 1);
    if let Some(path) = std::env::var_os("CONNECT_SIP_DTMF_FAILURE_OBSERVATIONS") {
        use std::io::Write;
        let path = std::path::PathBuf::from(path);
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".local/gate-6");
        assert!(path.is_absolute() && path.starts_with(root));
        let mut bytes = serde_json::to_vec(&json!({"algorithm":algorithm,"stopped":stopped,"sip_calls":peer.unique(),"info_packets":1})).unwrap();
        bytes.push(b'\n');
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_to_initial_sip_requires_independent_named_receive_permission() {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("missing-receive"),
        )
        .await;
    }
}
