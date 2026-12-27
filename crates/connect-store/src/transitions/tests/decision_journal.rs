//! CHANGE-01, RTEST-002 and RTEST-155. Exercise a real installed Session
//! and registered connections. The mounted owner alone settles a lost worker.
use super::{Fixture, Store};
use crate::{append_budget::measure_cost, EvidenceSource, Scope};
use connect_protocol::{
    transitions::{OperationAction, OperationRecord, OperationState, ReconcileOutcome},
    Limits,
};
use rusqlite::Connection;
use serde_json::json;
use std::sync::Arc;
#[path = "../../../tests/common/decision_journal.rs"]
mod verification;
use verification::{counts, one_append, verify_link};

/// Measure the mounted command, including authority derivation and the
/// original operation behind the decision. Only its append may write data.
fn measure<T>(store: &Store, label: &str, expected: (u64, u64), apply: impl FnOnce() -> T) -> T {
    let (value, cost) = measure_cost(store, label, expected, apply);
    assert_eq!(cost.reads, 0, "{label}: {cost:?}");
    value
}

pub(super) fn restart(mut f: Fixture) -> Fixture {
    f.offers.clear();
    let path = f.store.path().to_owned();
    let saved = f._session_host.take().unwrap().stop_for_restart();
    drop(f.store);
    f.store = Arc::new(Store::open_owned_for_test(&path, Limits::default()).unwrap());
    f._session_host = Some(f.store.restored_session_host_for_test(saved, &f.keys[0]));
    f
}

fn replay(
    f: &Fixture,
    action: &OperationAction,
    decision: &OperationRecord,
    target: &OperationRecord,
) {
    let answer = measure(&f.store, "decision replay", (0, 0), || {
        f.store
            .execute_operation_action(&f.keys[0], action.clone())
            .unwrap()
    });
    assert_eq!(answer, *decision);
    measure(&f.store, "decision and target status", (0, 0), || {
        assert_eq!(f.get(&decision.operation_id), *decision);
        assert_eq!(f.get(&target.operation_id), *target);
    });
}

#[test]
fn active_cancel_links_only_the_final_target_event_at_insert() {
    let f = Fixture::new();
    let original = f.admit("consult");
    assert_eq!(original.state, OperationState::Accepted);
    let sql = Connection::open(f.store.path()).unwrap();
    let before = counts(&sql);
    let action = OperationAction::Cancel {
        operation_id: "cancel-consult".into(),
        target_operation_id: "consult".into(),
        reason: None,
    };
    let decision = measure(&f.store, "cancel before submission", (1, 1), || {
        f.store
            .execute_operation_action(&f.keys[0], action.clone())
            .unwrap()
    });
    let target = f.get("consult");
    assert_eq!(target.record_id, original.record_id);
    assert_eq!(target.state, OperationState::Cancelled);
    assert_eq!(target.revision, original.revision + 1);
    assert_eq!(decision.state, OperationState::Completed);
    assert_eq!(
        decision.result,
        Some(json!({
            "target_operation_id":"consult", "state_at_decision":"cancelled",
            "disposition":"cancelled_before_commit", "evidence_id":null
        }))
    );
    one_append(&sql, before);
    verify_link(&f.store, &sql, &decision, &target, true);
    replay(&f, &action, &decision, &target);
    one_append(&sql, before);
    let f = restart(f);
    replay(&f, &action, &decision, &target);
    one_append(&sql, before);

    // Replaying as the same owner cannot bypass the current credential's
    // audience ceiling. This grant omits the original private recipient.
    let narrow = f
        .store
        .issue(
            &f.ids[0],
            Scope {
                recipients: vec![f.ids[1].clone()],
                ..Scope::operator()
            },
            crate::now() + 600,
        )
        .unwrap();
    for operation in [
        action,
        OperationAction::Get {
            operation_id: decision.operation_id.clone(),
        },
    ] {
        let refused = measure(&f.store, "restricted decision", (0, 0), || {
            f.store.execute_operation_action(&narrow.id, operation)
        });
        assert!(refused.is_err_and(|e| e.code == "forbidden"));
    }
}

fn reconcile(operation: &str, evidence: &str) -> OperationAction {
    OperationAction::Reconcile {
        operation_id: operation.into(),
        target_operation_id: "consult".into(),
        outcome: ReconcileOutcome::Failed,
        evidence_id: evidence.into(),
        release: None,
    }
}

#[test]
fn interrupted_and_terminal_reconcile_keep_one_original_link_each_across_restart() {
    let f = Fixture::new();
    let original = f.admit("consult");
    assert_eq!(original.state, OperationState::Accepted);
    let sql = Connection::open(f.store.path()).unwrap();
    let before = counts(&sql);
    // Generic workers cannot claim a mounted consultation. A request or
    // operator assertion cannot manufacture a definitive physical outcome.
    assert!(f
        .store
        .claim_transition(&f.keys[0], "consult", 60)
        .unwrap()
        .is_none());
    assert!(f
        .store
        .execute_operation_action(&f.keys[0], reconcile("too-early", "unattributed"))
        .is_err_and(|e| e.code == "reconciliation-required"));
    assert_eq!(counts(&sql), before);

    // End the writer epoch before any submission. Recovery settles the
    // abandoned original once. A later confirmation has its own revision.
    let f = restart(f);
    let target = f.get("consult");
    assert_eq!(target.record_id, original.record_id);
    assert_eq!(target.state, OperationState::Failed);
    assert_eq!(target.revision, original.revision + 1);
    assert!(target.effects.is_empty());
    one_append(&sql, before);
    let failed: u64 = sql
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1 AND revision=?2
         AND json_extract(CAST(body AS TEXT),'$.data.progress.record')=?3
         AND json_extract(CAST(body AS TEXT),'$.data.progress.state')='failed'
         AND json_type(CAST(body AS TEXT),'$.data.change.settle')='object'",
            rusqlite::params![
                connect_durable::session_journal::SUBJECT_NATIVE_CONTROL,
                target.revision,
                target.record_id
            ],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(failed, 1);
    let evidence = measure(&f.store, "private terminal evidence", (1, 0), || {
        f.store
            .record_transition_evidence(
                &f.keys[0],
                "consult",
                "failed-before-submission",
                EvidenceSource::OperatorAttestation,
                ReconcileOutcome::Failed,
                None,
            )
            .unwrap()
    });
    let before = counts(&sql);
    let forged = reconcile("confirm-failed", "unattributed");
    assert!(f
        .store
        .execute_operation_action(&f.keys[0], forged.clone())
        .is_err_and(|e| e.code == "forbidden"));
    assert_eq!(counts(&sql), before);
    let action = reconcile("confirm-failed", &evidence);
    let decision = measure(&f.store, "confirm terminal failure", (1, 1), || {
        f.store
            .execute_operation_action(&f.keys[0], action.clone())
            .unwrap()
    });
    assert_eq!(decision.state, OperationState::Completed);
    assert_ne!(decision.record_id, target.record_id);
    assert_eq!(
        decision.result,
        Some(json!({
            "target_operation_id":"consult", "state_at_decision":"failed",
            "disposition":"already_terminal", "evidence_id":evidence
        }))
    );
    one_append(&sql, before);
    verify_link(&f.store, &sql, &decision, &target, false);
    replay(&f, &action, &decision, &target);
    let f = restart(f);
    replay(&f, &action, &decision, &target);
    assert!(f
        .store
        .execute_operation_action(&f.keys[0], forged)
        .is_err_and(|e| e.code == "conflict"));
    one_append(&sql, before);
}
