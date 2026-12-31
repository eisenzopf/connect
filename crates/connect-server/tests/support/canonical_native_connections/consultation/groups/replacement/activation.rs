//! Actual signed native replacement under a blocked final Store transaction.
//! Scope: target revocation before public activation, not process-crash recovery.
use super::*;
#[path = "activation/crash.rs"]
pub(super) mod crash;
#[cfg(feature = "test-support")]
#[path = "activation/data_observer.rs"]
pub(super) mod data_observer;
#[cfg(feature = "test-support")]
#[path = "activation/pre_core.rs"]
pub(super) mod pre_core;
#[cfg(feature = "test-support")]
#[path = "activation/publication.rs"]
pub(super) mod publication;
#[cfg(feature = "test-support")]
#[path = "activation/route_enrollment.rs"]
pub(super) mod route_enrollment;

#[tokio::test]
async fn production_captured_replacement_revocation_never_publishes_ready_or_replays_movement() {
    exercise().await;
}

pub(super) async fn exercise() {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        true,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::RevokeBeforeReady,
    )
    .await;
}

fn absent(f: &Fixture, candidate: &str) {
    assert!(
        f.server
            .store
            .held_origin_for_test("native-session", candidate)
            .is_err_and(|e| e.code == "forbidden"),
        "unexpected live Session grant for {candidate}"
    );
}

// The signed Finish establishes Ready lineage. A subsequent disconnect
// must retire that generation even without another packet. A stopped
// movement must never publish Ready, including transiently before retirement.
fn publication_history(f: &Fixture, candidate: &str, record: &str) -> Vec<(i64, Value)> {
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    publications(&db, candidate, record)
}

fn publications(db: &rusqlite::Connection, candidate: &str, record: &str) -> Vec<(i64, Value)> {
    let mut q = db
        .prepare(
            "SELECT seq,subject_kind,body FROM durable_journal_facts
        WHERE subject_kind=8 OR (subject_kind=12 AND terminal=1 AND kind=5)
        ORDER BY seq",
        )
        .unwrap();
    let mut rows = q.query([]).unwrap();
    let mut history = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        let seq: i64 = row.get(0).unwrap();
        let body: Value = serde_json::from_slice(&row.get::<_, Vec<u8>>(2).unwrap()).unwrap();
        if row.get::<_, i64>(1).unwrap() == 8 {
            if let Some(lineage) = body["lineage"].as_array() {
                for entry in lineage.iter().filter(|l| l["connection_id"] == candidate) {
                    history.push((seq, entry.clone()));
                }
            }
        } else {
            let finish = &body["change"]["Finish"];
            if finish["state"] != "Succeeded" {
                continue;
            }
            let bytes: Vec<u8> = serde_json::from_value(finish["payload"].clone()).unwrap();
            let mut receipt: Value = serde_json::from_slice(&bytes).unwrap();
            if receipt["connection_id"] == candidate
                || receipt["native_activation"]["operation_record_id"] == record
            {
                assert_eq!(receipt["native_activation"]["operation_record_id"], record);
                assert_eq!(receipt["connection_id"], candidate);
                // completed_movement verifies the exact internal tuple.
                // History compares only the public operation payload.
                receipt
                    .as_object_mut()
                    .unwrap()
                    .remove("retained_receiver_revision");
                history.push((seq, receipt));
            }
        }
    }
    history
}

pub(super) fn unpublished(f: &Fixture, candidate: &str, record: &str) {
    absent(f, candidate);
    assert!(publication_history(f, candidate, record).is_empty());
}

pub(super) fn stopped_without_ready(f: &Fixture, candidate: &str, record: &OperationRecord) {
    let result = record.result.as_ref().unwrap();
    assert_eq!(result["activation_state"], "stopped");
    assert!(result["readiness"].is_null());
    assert!(result["physical_readiness"].is_object());
    assert_eq!(result["generation"], 2);
    assert_eq!(result["connection_id"], candidate);
    assert_eq!(result["replaces"], "codec-target");
    assert_eq!(result["retained_connection_ids"], json!(["codec-source"]));
    assert_eq!(result["admitted_connection_ids"], json!([candidate]));
    assert_eq!(
        result["retired_connection_ids"],
        json!(["codec-target", candidate])
    );
    absent(f, candidate);
    let history = publication_history(f, candidate, &record.record_id);
    assert_eq!(
        history.len(),
        1,
        "only the signed stopped receipt is permitted: {history:?}"
    );
    assert_eq!(&history[0].1, result);
}

#[cfg(feature = "test-support")]
async fn settled(f: &Fixture, operation: &str, slots: usize) {
    operation_watch::checkpoint(
        f,
        operation,
        tokio::time::Instant::now() + Duration::from_secs(5),
        || {
            let snapshot = f.server.service.canonical_runtime_snapshot().unwrap();
            (snapshot.connections == slots && snapshot.replacement_preparations == 0).then_some(())
        },
    )
    .await;
}

#[cfg(feature = "test-support")]
#[path = "activation/continuation.rs"]
pub(super) mod continuation;

#[cfg(feature = "test-support")]
#[path = "activation/private_continuation.rs"]
mod private_continuation;

#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_published_replacement_lifecycle_uses_original_entry_under_registry_contention()
{
    lifecycle_registry_busy(false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_published_replacement_lifecycle_retains_current_target_revocation_after_registry_contention(
) {
    lifecycle_registry_busy(true).await;
}

#[cfg(feature = "test-support")]
async fn lifecycle_registry_busy(revoke_target_key: bool) {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, revoke_target_key)),
        false,
        false,
        ActivationAudit::LifecycleRegistryBusy,
    )
    .await;
}
