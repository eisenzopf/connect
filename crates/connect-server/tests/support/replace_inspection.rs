//! Replace step E-e: fixture reads of a runtime `connection.replace`.
//!
//! A runtime replace lives in Session owner memory and connect-durable, not
//! the Store. These read it through the one operation dispatch, the durable
//! record and the owner's test-only view. They restate checks that read the
//! dropped Store replace tables (`native_replacements`, its steps and
//! candidates, and `operation_effects` for replace).
use super::Fixture;
use connect_protocol::transitions::{OperationAction, OperationState};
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
/// E-e: how often the owner took `phase` (full Debug string or variant name).
pub(crate) fn replace_phase_count(view: &connect_service::ReplaceInspection, phase: &str) -> usize {
    view.owner.as_ref().map_or(0, |o| {
        o.phases
            .iter()
            .filter(|p| {
                *p == phase || p.split(|c: char| !c.is_alphanumeric()).next() == Some(phase)
            })
            .count()
    })
}
/// E-e: the old Store effect providers restated against D6. Prepare,
/// allocate, start and readiness are owner phases (never durable); the commit
/// is the replace's one durable cut begin, settled confirmed.
pub(crate) fn replace_confirmed(view: &connect_service::ReplaceInspection, provider: &str) -> bool {
    match provider {
        "native-replacement-prepare" => replace_phase_count(view, "Prepared") == 1,
        "native-replacement-allocate" => replace_phase_count(view, "Allocated") == 1,
        "native-replacement-start" => replace_phase_count(view, "Started") == 1,
        "native-replacement-attach" => replace_media_phase(view, "attach"),
        "native-replacement-activate" => replace_media_phase(view, "activate"),
        "native-replacement-readiness" => replace_media_phase(view, "readiness"),
        "native-replacement-commit" => {
            replace_phase_count(view, "Committed") == 1
                && view.durable_effects.len() == 1
                && view.durable_effects[0].state == "confirmed"
        }
        other => panic!("no D6 restatement for effect provider {other}"),
    }
}
/// E-e: "every effect attempt <= 1": no owner stage became uncertain (a
/// retry follows only uncertainty) and at most one durable begin exists.
pub(crate) fn replace_single_attempts(view: &connect_service::ReplaceInspection) -> bool {
    view.owner
        .as_ref()
        .is_none_or(|o| !o.phases.iter().any(|p| p.contains("Uncertain")))
        && view.durable_effects.len() <= 1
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
/// E-e: the owner recorded media `phase` successfully exactly once.
pub(crate) fn replace_media_phase(view: &connect_service::ReplaceInspection, phase: &str) -> bool {
    let wanted = format!("phase: {phase:?}");
    view.owner.as_ref().is_some_and(|o| {
        o.phases
            .iter()
            .filter(|p| {
                p.starts_with("MediaPhaseRecorded") && p.contains(&wanted) && p.contains("ok: true")
            })
            .count()
            == 1
    })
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
