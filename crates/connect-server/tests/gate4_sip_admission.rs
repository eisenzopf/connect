//! A storage failure before the call is claimed must not send a SIP INVITE.
#![allow(clippy::unwrap_used)]
mod gate3_support;
#[path = "support/outbound_sip.rs"]
mod outbound_sip;
use connect_protocol::{Operation, Outcome, SipLeg};
use outbound_sip::OutboundHarness;
use rusqlite::Connection;
use std::time::Duration;

fn leg(harness: &OutboundHarness, operation: Operation) -> SipLeg {
    match harness.execute(operation) {
        Outcome::SipLeg(leg) => leg,
        other => panic!("expected a phone call, got {other:?}"),
    }
}

/// The durable claim is the last write before anything is sent. What follows
/// it until the INVITE is decided in memory.
#[tokio::test(flavor = "multi_thread")]
async fn final_admission_write_failure_preserves_receipt_and_sends_no_invite() {
    let harness = OutboundHarness::start().await;
    let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let database = Connection::open(harness.server.store.path()).unwrap();
    database
        .execute_batch(
            "CREATE TRIGGER claim_fault BEFORE INSERT ON durable_journal_facts
             WHEN NEW.mutation_id GLOB 'telephone_progress_sip_*'
             BEGIN SELECT RAISE(ABORT,'fixture-write-failure'); END;",
        )
        .unwrap();
    let dial = Operation::SipDial {
        request_id: "fault-dial".into(),
        conversation_id: harness.conversation_id.clone(),
        session_id: harness.session_id.clone(),
        destination: format!("sip:peer@{}", peer.local_addr().unwrap()),
    };
    let accepted = leg(&harness, dial.clone());
    // Failure supervision is authoritative evidence that the worker stopped;
    // an absence of packets for an arbitrary sleep would not establish that.
    tokio::time::timeout(
        Duration::from_secs(5),
        harness.server.service.readiness.failed(),
    )
    .await
    .unwrap();
    let readiness = harness.server.service.readiness.snapshot();
    assert!(readiness
        .components
        .iter()
        .any(|c| c.component == "sip-outbound" && c.reason == "worker-exited"));
    let current = leg(
        &harness,
        Operation::SipStatus {
            conversation_id: harness.conversation_id.clone(),
            sip_leg_id: accepted.id.clone(),
        },
    );
    assert_eq!(current.state, "pending", "an unclaimed call only waits");
    assert_eq!(current.connection_id, None);
    let count = |mutation: &str| -> u64 {
        database
            .query_row(
                "SELECT COUNT(*) FROM durable_journal_facts WHERE mutation_id GLOB ?1",
                [mutation],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(count("telephone_progress_sip_*"), 0);
    let mut packet = [0; 4096];
    assert!(
        tokio::time::timeout(Duration::from_millis(200), peer.recv_from(&mut packet))
            .await
            .is_err()
    );

    // Repair the fixture before replaying, preserving the accepted mutation ID
    // and its receipt rather than submitting a new call.
    database.execute_batch("DROP TRIGGER claim_fault;").unwrap();
    assert_eq!(leg(&harness, dial), accepted);
    assert_eq!(count("fault-dial"), 1);
    harness.client.close().await;
    let failure = harness.server.shutdown().await.unwrap_err();
    assert!(
        failure.to_string().contains("storage-unavailable"),
        "{failure}"
    );
}
