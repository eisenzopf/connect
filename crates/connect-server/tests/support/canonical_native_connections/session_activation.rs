//! Actual signed peers and direction-appropriate RTP, never injected readiness.
use super::*;
use connect_protocol::events::{JournalData, SessionStarted};

const SESSION: &str = "native-session";
const FIRST: &str = "activation-first";
const SECOND: &str = "activation-second";
const PEER: &str = "activation-peer";

pub(super) async fn observed(f: &Fixture, cid: &str, expected: &[&str], phase: &str) -> u64 {
    let (view, flows, start) = tokio::time::timeout(
        Duration::from_secs(5),
        f.server
            .service
            .session_activation_for_test(cid, SESSION, expected.len()),
    )
    .await
    .unwrap_or_else(|_| panic!("no confirmed Session observation for {expected:?}"))
    .expect("installed Session owner");
    assert_eq!(view.id, SESSION);
    assert_eq!(view.conversation_id, cid);
    assert_eq!(view.state, phase);
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    assert_eq!(
        flows.iter().map(|f| f.connid.as_str()).collect::<Vec<_>>(),
        expected
    );
    let participants = flows
        .iter()
        .map(|f| f.participant_id.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if phase == "active" {
        let started = start.expect("confirmed activation");
        assert_eq!(participants.len(), 2);
        assert_eq!(started.active_connections, flows);
        assert_eq!(
            started
                .participants_present
                .iter()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>(),
            participants
        );
    } else {
        assert!(
            start.is_none(),
            "a partial or ended Session must not have started"
        );
        assert!(
            participants.len() <= 1,
            "two local Connections must belong to the same Participant"
        );
    }
    view.topology_revision
}

// One read-only audit of the immutable journal after the exchange. Live
// progress, including the second device without a wire event, comes from Rust.
fn starts(f: &Fixture, cid: &str) -> Vec<SessionStarted> {
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    participants::observed_lifecycle(&db, cid)
        .into_iter()
        .filter_map(|event| match event {
            JournalData::SessionStarted(start) => Some(start),
            _ => None,
        })
        .collect()
}

async fn signed_start(client: &mut CanonicalClient, cid: &str) -> Envelope {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = client.receive().await.unwrap();
            if frame.kind() == "session.started" {
                assert_eq!(frame.original()["cid"], cid);
                assert_eq!(frame.original()["sid"], SESSION);
                return frame;
            }
            assert!(
                matches!(
                    frame.kind(),
                    "session.participant.joined"
                        | "connection.ready"
                        | "stream.opened"
                        | "connection.quality"
                ),
                "{:?}",
                frame.original()
            );
        }
    })
    .await
    .unwrap()
}

async fn publish(client: &mut CanonicalClient, cid: &str, name: &str) -> u16 {
    let answer=negotiate_av(client,cid,&format!("{name}-offer"),name,json!([{"id":format!("{name}-voice"),"kind":"audio","direction":"sendonly","codec_preferences":["g.711-mu"]}])).await;
    answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}
#[tokio::test]
async fn production_session_activation_waits_for_each_accepted_participant_not_connection_count_or_metadata(
) {
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 12).await;
        ready_endpoint(&f).await;
        let mut caller = CanonicalClient::open(f.client.clone()).await.unwrap();
        let cid = session(&f, &mut caller).await;
        let config = party_with_streams(&f, &f.peer.identity_id, 238, true);
        let mut peer = CanonicalClient::open(config.clone()).await.unwrap();
        let first = publish(&mut caller, &cid, FIRST).await;
        wait_native_operation(&f, &f.client.credential, &cid, "activation-first-offer").await;
        observed(&f, &cid, &[], "accepted").await;
        participants::flow(&caller, first, 1).await;
        observed(&f, &cid, &[FIRST], "accepted").await;
        let second = publish(&mut caller, &cid, SECOND).await;
        wait_native_operation(&f, &f.client.credential, &cid, "activation-second-offer").await;
        assert_ne!(first, second, "handles on this physical peer cannot alias");
        participants::flow(&caller, second, 101).await;
        observed(&f, &cid, &[FIRST, SECOND], "accepted").await;
        let third = publish(&mut peer, &cid, PEER).await;
        wait_native_operation(&f, &config.credential, &cid, "activation-peer-offer").await;
        // Negotiation alone cannot supply the other Participant's flow.
        observed(&f, &cid, &[FIRST, SECOND], "accepted").await;
        participants::flow(&peer, third, 201).await;
        observed(&f, &cid, &[FIRST, SECOND, PEER], "active").await;
        let (started, caller_start) = tokio::join!(
            signed_start(&mut peer, &cid),
            signed_start(&mut caller, &cid)
        );
        assert_eq!(
            caller_start.original()["payload"],
            started.original()["payload"]
        );
        let body = &started.original()["payload"];
        assert_eq!(body["participants_present"].as_array().unwrap().len(), 2);
        let connections = body["active_connections"].as_array().unwrap();
        assert_eq!(connections.len(), 3);
        assert_eq!(
            connections
                .iter()
                .map(|c| c["connid"].as_str().unwrap())
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from([
                "activation-first",
                "activation-second",
                "activation-peer"
            ])
        );
        let original = f
            .server
            .store
            .session_started_template(&cid, "native-session")
            .unwrap();
        participants::flow(&caller, first, 301).await;
        assert_eq!(
            f.server
                .store
                .session_started_template(&cid, "native-session")
                .unwrap(),
            original
        );
        observed(&f, &cid, &[FIRST, SECOND, PEER], "active").await;
        assert_eq!(starts(&f, &cid), vec![original.0]);
        if let Some(path) = std::env::var_os("CONNECT_G6_SESSION_ACTIVATION_SAMPLES") {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap();
            writeln!(file,"{}",json!({"algorithm":algorithm,"started":started.original(),"same_peer_handles":[first,second],"peer_handle":third,"accepted_without_all_ready":true,"negotiation_without_flow_is_not_active":true})).unwrap();
        }
        caller.close();
        peer.close();
        f.server.shutdown().await.unwrap();
    }
}
#[tokio::test]
async fn production_session_ended_before_all_accepted_ready_never_emits_a_start() {
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 12).await;
        ready_endpoint(&f).await;
        let mut caller = CanonicalClient::open(f.client.clone()).await.unwrap();
        let cid = session(&f, &mut caller).await;
        let handle = publish(&mut caller, &cid, "activation-aborted").await;
        wait_native_operation(&f, &f.client.credential, &cid, "activation-aborted-offer").await;
        participants::flow(&caller, handle, 1).await;
        let revision = observed(&f, &cid, &["activation-aborted"], "accepted").await;
        caller
            .session_command(Request {
                operation_id: "end-incomplete-activation".into(),
                conversation_id: cid.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(revision),
                action: Action::End {
                    reason_code: 200,
                    reason: "Ended before all accepted Participants were ready".into(),
                },
            })
            .await
            .unwrap();
        observed(&f, &cid, &[], "ended").await;
        assert!(starts(&f, &cid).is_empty());
        caller.close();
        f.server.shutdown().await.unwrap();
    }
}
