//! Replace step E-e: fixture reads of a runtime `connection.replace`.
//!
//! A runtime replace lives in Session owner memory and connect-durable, not
//! the Store. These read it through the one operation dispatch, the durable
//! record and the owner's test-only view. They restate checks that read the
//! dropped Store replace tables (`native_replacements`, its steps and
//! candidates, and `operation_effects` for replace).
use super::Fixture;
/// E-e (round 3): the strict helpers, one copy shared with the consultation
/// groups and sdk_handles suites (replace_confirmed, single_attempts,
/// stage_once, assert_media_phase, begins).
#[path = "replace_strict.rs"]
mod replace_strict;
use connect_protocol::transitions::{OperationAction, OperationState};
pub(crate) use replace_strict::*;
use std::time::Duration;

/// E-e: a runtime replace's record, through the one operation dispatch.
pub(crate) async fn replace_record(
    f: &Fixture,
    credential: &str,
    operation: &str,
) -> connect_protocol::transitions::OperationRecord {
    f.server
        .service
        .replace_operation_for_test(
            credential,
            OperationAction::Get {
                operation_id: operation.into(),
            },
        )
        .await
        .unwrap()
        .expect("runtime replace")
}
pub(crate) async fn replace_view(
    f: &Fixture,
    credential: &str,
    operation: &str,
) -> connect_service::ReplaceInspection {
    f.server
        .service
        .replace_inspection_for_test(credential, operation)
        .await
        .unwrap()
        .expect("runtime replace")
}
/// E-e: wait for a runtime replace to complete, through the one dispatch.
pub(crate) async fn replace_completed(
    f: &Fixture,
    credential: &str,
    operation: &str,
) -> connect_protocol::transitions::OperationRecord {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r = replace_record(f, credential, operation).await;
            if r.state == OperationState::Completed {
                return r;
            }
            assert!(
                matches!(
                    r.state,
                    OperationState::Accepted
                        | OperationState::Preparing
                        | OperationState::Committing
                ),
                "{r:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("runtime replace completion")
}
/// E-e: a runtime replace by operation ID, through the submitting
/// credential the owner holds: (record, inspection, candidate connection).
pub(crate) async fn replace_by_operation(
    f: &Fixture,
    operation: &str,
) -> (
    connect_protocol::transitions::OperationRecord,
    connect_service::ReplaceInspection,
    String,
) {
    let owner = f
        .server
        .service
        .replace_owner_for_test(operation)
        .expect("owner holds the replace");
    let candidate = owner
        .candidate
        .as_ref()
        .expect("owner names the candidate")
        .connection_id
        .clone();
    (
        replace_record(f, &owner.credential, operation).await,
        replace_view(f, &owner.credential, operation).await,
        candidate,
    )
}
/// E-e (round 3 item 2): "every effect attempt <= 1", strictly: see
/// `single_attempts` (the owner is required; no repeated begin, no
/// uncertainty, no repeated phase, durable begins of explicit kind).
pub(crate) fn replace_single_attempts(view: &connect_service::ReplaceInspection) -> bool {
    single_attempts(view).is_ok()
}
