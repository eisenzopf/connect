//! gate4_sip_admission as a public-client behaviour test on the runtime
//! telephone path (CONNECT_TELEPHONY_PATH=runtime): a storage fault at the
//! dial begin's connect-durable write sends no INVITE, stops the outbound
//! worker (`worker-exited`), is never shown as a remote rejection, and a
//! same-ID replay returns the one original leg.
//!
//! The fault is genuine: a SQLite trigger in the installation's own file
//! aborts the `durable_external_effects` insert for the SIP initial
//! provider, so connect-durable's real begin statement fails.

use crate::sip_phone::{live_connections, Line, Phone, INVITE, SESSION};
use rvoip_uctp::v2::payloads::OperationState;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread")]
async fn a_storage_fault_at_dial_begin_sends_no_invite_and_is_not_a_remote_rejection() {
    if std::env::var("CONNECT_TELEPHONY_PATH").ok().as_deref() != Some("runtime") {
        // Recorded as a skip in the round report: the old path writes its
        // dial begin to connect-store (the original gate4 test covers it).
        eprintln!("SKIPPED: requires CONNECT_TELEPHONY_PATH=runtime");
        return;
    }
    let phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    let database = rusqlite::Connection::open(line.database_path()).unwrap();
    database
        .execute_batch(
            "CREATE TRIGGER dial_begin_fault BEFORE INSERT ON durable_external_effects \
             BEGIN SELECT RAISE(ABORT,'fixture-write-failure'); END;",
        )
        .unwrap();
    let readiness = line.readiness();

    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    // Supervision is the evidence that the worker stopped, not a quiet sleep.
    tokio::time::timeout(Duration::from_secs(10), readiness.failed())
        .await
        .expect("the uncertain dial begin stops the outbound worker");
    assert!(readiness
        .snapshot()
        .components
        .iter()
        .any(|c| c.component == "sip-outbound" && c.reason == "worker-exited"));
    // `session.invite` settles on the Session receipt; the leg's own end is
    // not a public operation state (reported as an API gap).
    let settled = line.settled(INVITE).await;
    assert_ne!(
        settled,
        OperationState::Failed,
        "the Session receipt stands"
    );
    let record = line
        .client
        .operation_get(INVITE, line.scope(None, INVITE))
        .await
        .unwrap();
    let problem = record.problem.clone().unwrap_or_default().to_string();
    assert!(
        !problem.contains("refused") && !problem.contains("rejected"),
        "a storage fault is never a remote rejection: {problem}"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(phone.offered(), 0, "no INVITE reached the phone");
    let items = line.snapshot().await;
    let snapshot = serde_json::to_string(&items).unwrap();
    assert!(
        !snapshot.contains("\"rejected\"") && !snapshot.contains("remote-rejected"),
        "the public snapshot never shows a remote rejection"
    );
    assert!(
        live_connections(&items, SESSION, &line.callee).is_empty(),
        "no phone leg is live"
    );

    // Repair the fixture, then replay the same logical operation.
    database
        .execute_batch("DROP TRIGGER dial_begin_fault;")
        .unwrap();
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    assert_eq!(line.settled(INVITE).await, settled);
    let replayed = line
        .client
        .operation_get(INVITE, line.scope(None, INVITE))
        .await
        .unwrap();
    assert_eq!(
        replayed.record_id, record.record_id,
        "a same-ID replay returns the original operation"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(phone.offered(), 0, "the replay places no second leg");
    let items = line.snapshot().await;
    assert!(
        live_connections(&items, SESSION, &line.callee).is_empty(),
        "the replay made no live leg"
    );
    let _ = line.shutdown_result().await;
}
