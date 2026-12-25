//! Real canonical native peers, actual UDP SIP, and controlled metadata failure.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_mixed_session_activation_waits_for_actual_native_and_sip_readiness_with_exact_capabilities(
) {
    for algorithm in ["EdDSA", "ES256"] {
        activation(algorithm, 0, false).await;
        activation(algorithm, 8, false).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sip_last_ready_recovers_recording_without_redial_or_another_native_packet() {
    for algorithm in ["EdDSA", "ES256"] {
        activation(algorithm, 0, true).await;
    }
}
async fn activation(algorithm: &str, payload: u8, stall_connected: bool) {
    let ConfiguredInitial { f, peer, .. } =
        configured_initial_for(algorithm, Some(payload), 30).await;
    ready_endpoint(&f).await;
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    if stall_connected {
        db.execute_batch("CREATE TRIGGER reject_initial_connected BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=39 AND json_extract(CAST(NEW.body AS TEXT),'$.sip.action.ready') IS NOT NULL BEGIN SELECT RAISE(ABORT,'isolated connected record failure'); END;").unwrap();
    }
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("mixed-activation-room", input)
        .await
        .unwrap();
    let target = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let request = connect_protocol::session_control::Request {
        operation_id: "mixed-activation-invite".into(),
        conversation_id: room.id.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: None,
        action: connect_protocol::session_control::Action::Invite {
            participants: vec![target.clone()],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["g.711-mu","g.711-a"]}),
        },
    };
    let admission = journal::Admission::arm(&f, &room.id, "native-session");
    let invited = signed_invite(&mut client, &request).await;
    let receipt = invited.receipt;
    if stall_connected {
        admission.answered(&db).await;
    } else {
        let connected = admission.wait(&db, false).await;
        assert_eq!(connected.participant, target);
    }
    // The app hears that the phone answered without asking again.
    let codec = if payload == 8 { "g.711-a" } else { "g.711-mu" };
    acceptance_relay(
        &mut client,
        &request,
        &target,
        &json!({"audio":[codec]}),
        vec![invited.request],
    )
    .await;
    assert_eq!(phase(&f), "accepted");
    assert_eq!(
        starts(&db, &room.id).len(),
        0,
        "SIP alone cannot cover the accepted native Participant"
    );
    assert_eq!(peer.unique(), 1);
    let answer=crate::canonical_native_connections::negotiate_av(&mut client,&room.id,"mixed-native-offer","mixed-native",json!([
        {"id":"mixed-native-voice","kind":"audio","direction":"sendonly","codec_preferences":["g.711-mu"]}
    ])).await;
    wait_native_operation(&f, &f.client.credential, &room.id, "mixed-native-offer").await;
    assert_eq!(
        phase(&f),
        "accepted",
        "native negotiation alone is not ready flow"
    );
    let handle = answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    crate::canonical_native_connections::participants::flow(&client, handle, 1).await;
    let (_, flows, _) = tokio::time::timeout(
        Duration::from_secs(5),
        f.server
            .service
            .session_activation_for_test(&room.id, "native-session", 1),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(flows.iter().any(|flow| flow.connid == "mixed-native"));
    if stall_connected {
        assert_eq!(phase(&f),"accepted","actual SIP admission with an unrecorded ready observation cannot be fabricated from provisional metadata");
        assert_eq!(starts(&db, &room.id).len(), 0);
        admission.answered(&db).await;
        assert!(admission.read(&db).is_none());
        db.execute_batch("DROP TRIGGER reject_initial_connected;")
            .unwrap();
        // The existing SIP controller and ready observation must be recorded.
        // Send no further native datagrams and never request another SIP call.
    }
    tokio::time::timeout(Duration::from_secs(8), async {
        while phase(&f) != "active" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let started = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = client.receive().await.unwrap();
            if frame.kind() == "session.started" {
                break frame;
            }
            assert!(
                matches!(
                    frame.kind(),
                    "session.participant.joined"
                        | "connection.ready"
                        | "stream.opened"
                        | "connection.quality"
                        | "recording.vcon-ready"
                ),
                "{:?}",
                frame.original()
            );
        }
    })
    .await
    .unwrap();
    assert_eq!(started.original()["signature"]["alg"], algorithm);
    let mut recorded = starts(&db, &room.id);
    assert_eq!(recorded.len(), 1);
    let fact = recorded.pop().unwrap();
    assert_eq!(fact.participants_present.len(), 2);
    assert_eq!(fact.active_connections.len(), 2);
    assert_eq!(
        fact.active_connections
            .iter()
            .map(|c| c.transport.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from(["quic", "sip-interop"])
    );
    let caps = &fact.negotiated_capabilities;
    if payload == 0 {
        assert_eq!(caps["audio_codecs"].as_array().unwrap().len(), 1);
        assert_eq!(caps["audio_codecs"][0]["name"], "g.711-mu");
    } else {
        assert_eq!(
            caps["audio_codecs"],
            json!([]),
            "different selected formats cannot be reported as a common format"
        );
        let exact = caps["connections"].as_array().unwrap();
        assert_eq!(exact.len(), 2);
        assert_eq!(
            exact
                .iter()
                .map(|c| c["capabilities"]["audio_codecs"][0]["name"]
                    .as_str()
                    .unwrap())
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from(["g.711-mu", "g.711-a"])
        );
    }
    assert_eq!(client.session_command(request).await.unwrap(), receipt);
    assert_eq!(starts(&db, &room.id), [fact]);
    assert_eq!(peer.unique(), 1);
    // One allocation, one signalling attempt and one confirmed answer.
    let connected = admission.wait(&db, false).await;
    assert!(journal::submitted_once(&db, &connected.call));
    if let Some(path) = std::env::var_os("CONNECT_G6_MIXED_ACTIVATION_SAMPLES") {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(file,"{}",json!({"algorithm":algorithm,"sip_payload":payload,"sip_last_storage_recovery":stall_connected,"native_packets_after_sip_recording_released":0,"unique_sip_calls":peer.unique(),"started":started.original()})).unwrap();
    }
    client.close();
    f.server.shutdown().await.unwrap();
    assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
}
fn phase(f: &Fixture) -> String {
    session_now(f).state
}
pub(super) fn starts(
    db: &rusqlite::Connection,
    conversation: &str,
) -> Vec<connect_protocol::events::SessionStarted> {
    crate::canonical_native_connections::participants::observed_lifecycle(db, conversation)
        .into_iter()
        .filter_map(|event| match event {
            connect_protocol::events::JournalData::SessionStarted(start) => Some(start),
            _ => None,
        })
        .collect()
}
