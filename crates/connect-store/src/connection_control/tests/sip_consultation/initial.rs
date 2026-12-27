//! Controlled call-intent/dialog custody. These are not physical SIP proofs.
use super::*;
use crate::runtime_membership::topology::attempts::control as roots;
use crate::transitions::private_execution::sip::{
    fixture::{invalidate, permits, proof},
    Action as ChildAction,
};
use crate::{InitialTelephoneOrigin, InitialTelephoneParent, InitialTelephoneSignaling};
use connect_protocol::transitions::OperationState as State;
use std::sync::Arc;
mod answer;
pub(super) mod faults;
mod readiness;

struct ControlledAbsent(bool);
impl crate::TelephoneConnectionRuntimeObservation for ControlledAbsent {
    fn observe_absent(&self, id: &str, generation: u64) -> Result<()> {
        if self.0 && id == "controlled-private-core" && generation == 1 {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
}

fn prepared() -> (
    Fixture,
    NativeConsultationOrigin,
    InitialTelephonePolicy,
    crate::SipConsultationReservation,
    InitialTelephoneOrigin,
) {
    let (f, parent, policy) = fixture();
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&parent, policy.clone())
        .unwrap();
    let initial = f
        .store
        .prepare_private_initial_telephone(&reservation)
        .unwrap();
    (f, parent, policy, reservation, initial)
}
pub(super) fn signaling(
    f: &Fixture,
    initial: &InitialTelephoneOrigin,
) -> Arc<InitialTelephoneSignaling> {
    let attempt = Arc::new(
        f.store
            .begin_initial_telephone_allocation(initial)
            .unwrap()
            .unwrap(),
    );
    f.store
        .record_initial_telephone_allocation(
            &attempt,
            "controlled-private-core",
            "private-call@loopback",
        )
        .unwrap();
    Arc::new(
        f.store
            .begin_initial_telephone_signaling(attempt)
            .unwrap()
            .unwrap(),
    )
}

#[test]
fn private_call_intent_uses_original_consultation_and_reserved_id_without_public_invitation() {
    let (mut f, parent, policy) = fixture();
    f.engage_session();
    f.store.limits.connections = 4;
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&parent, policy)
        .unwrap();
    let before = counts(&f);
    let initial = f
        .store
        .prepare_private_initial_telephone(&reservation)
        .unwrap();
    assert_eq!(initial.connection_id(), reservation.connection_id());
    assert!(
        matches!(&initial.source().parent,InitialTelephoneParent::Consultation { record_id,connection_id } if record_id==parent.record_id() && connection_id==reservation.connection_id())
    );
    assert_eq!(
        initial
            .source()
            .audience
            .iter()
            .map(|m| m.participant_id.clone())
            .collect::<std::collections::BTreeSet<_>>(),
        [f.pids[0].clone(), f.pids[2].clone()].into()
    );
    assert_eq!(
        crate::connection_control::occupied_connections(&f.store.connection().unwrap()).unwrap(),
        4
    );
    let receipt = proof(&f.store, parent.record_id());
    assert_eq!(receipt.actions.len(), 1);
    assert!(receipt.notices.is_empty());
    assert_eq!(receipt.state, State::Accepted);
    assert_eq!(receipt.start.record, initial.record_id());
    assert_eq!(&receipt.start.source, initial.source());
    assert_eq!(receipt.start.source.audience.len(), 2);
    assert_eq!(receipt.start.credential, f.keys[0]);
    let c = f.store.connection().unwrap();
    let root = roots::row(&c, parent.record_id(), false).unwrap().unwrap();
    assert_eq!(root.record.command_type, "session.consult");
    assert_eq!(root.record.state, State::Accepted);
    assert!(root.worker.is_none());
    // No legacy table or public invitation is created by the signed intent.
    for table in [
        "operations",
        "initial_telephone_operations",
        "operation_control_receipts",
    ] {
        let id = if table == "operations" {
            "record_id"
        } else {
            "operation_record_id"
        };
        assert_eq!(
            c.query_row(
                &format!("SELECT count(*) FROM main.{table} WHERE {id} IN (?1,?2)"),
                params![initial.record_id(), parent.record_id()],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
    }
    drop(c);
    let after = counts(&f);
    assert_eq!(after[1], before[1]);
    assert_eq!(after[3], before[3]);
    assert_eq!(after[2], before[2] + 1);
}

#[test]
fn mounted_private_dialog_reads_and_replays_require_no_sql() {
    let (f, _, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let (_, cost) =
        crate::append_budget::measure_cost(&f.store, "private signal interval", (0, 0), || {
            let read = f.store.initial_telephone_signaling_read(&signal).unwrap();
            assert!(read.current());
            assert_eq!(
                read.runtime_connection_id(),
                Some("controlled-private-core")
            );
            assert_eq!(read.sip_call_id(), Some("private-call@loopback"));
            drop(read);
            assert!(f
                .store
                .begin_initial_telephone_allocation(&initial)
                .unwrap()
                .is_none());
        });
    assert_eq!(cost.reads, 0, "{cost:?}");
}

#[test]
fn private_call_replay_and_once_only_allocation_preserve_canonical_and_physical_ids() {
    let (f, parent, _, reservation, initial) = prepared();
    let before = (
        f.count("connections"),
        f.count("operations"),
        f.count("journal"),
    );
    let again = f
        .store
        .prepare_private_initial_telephone(&reservation)
        .unwrap();
    assert_eq!(again.record_id(), initial.record_id());
    assert_eq!(again.operation_id(), initial.operation_id());
    assert_eq!(again.connection_id(), initial.connection_id());
    let attempt = Arc::new(
        f.store
            .begin_initial_telephone_allocation(&initial)
            .unwrap()
            .unwrap(),
    );
    assert!(f
        .store
        .begin_initial_telephone_allocation(&again)
        .unwrap()
        .is_none());
    assert!(f
        .store
        .begin_initial_telephone_signaling(attempt.clone())
        .is_err());
    for _ in 0..2 {
        f.store
            .record_initial_telephone_allocation(
                &attempt,
                "controlled-private-core",
                "private-call@loopback",
            )
            .unwrap();
    }
    assert!(f
        .store
        .record_initial_telephone_allocation(&attempt, "other-core", "private-call@loopback")
        .is_err());
    assert!(f
        .store
        .record_initial_telephone_allocation(
            &attempt,
            "controlled-private-core",
            "other-call@loopback"
        )
        .is_err());
    let signal = f
        .store
        .begin_initial_telephone_signaling(attempt.clone())
        .unwrap()
        .unwrap();
    assert_eq!(signal.runtime_connection_id(), "controlled-private-core");
    assert_eq!(signal.sip_call_id(), "private-call@loopback");
    assert!(f
        .store
        .begin_initial_telephone_signaling(attempt)
        .unwrap()
        .is_none());
    let replay = f
        .store
        .prepare_private_initial_telephone(&reservation)
        .unwrap();
    assert_eq!(replay.record_id(), initial.record_id());
    assert_eq!(f.count("connections"), before.0);
    assert_eq!(f.count("operations"), before.1);
    let child = proof(&f.store, parent.record_id());
    assert!(
        matches!(child.actions.as_slice(),[ChildAction::Prepare(_),ChildAction::Allocate(_),ChildAction::Allocated(core,call),ChildAction::Signal(effect)] if core=="controlled-private-core" && call=="private-call@loopback" && !effect.is_empty())
    );
    assert_eq!(child.effect_state, Some(json!("submitting")));
    assert_eq!(f.count("journal"), before.2 + 3);
    assert!(child.closure.is_none());
}

#[test]
fn private_call_intervals_fence_complete_original_execution_and_route_and_release_idle_readers() {
    let (f, _, policy, _, initial) = prepared();
    let attempt = f
        .store
        .begin_initial_telephone_allocation(&initial)
        .unwrap()
        .unwrap();
    let read = f.store.initial_telephone_allocation_read(&attempt).unwrap();
    assert!(read.current());
    assert!(read.source().is_private_candidate());
    assert_eq!(
        read.endpoint_actor().credential_id,
        policy.endpoint_credential_id
    );
    assert_eq!(read.route_actor().credential_id, policy.route_credential_id);
    for key in &f.keys {
        let identity = f.store.revalidate(key).unwrap().identity_id;
        assert!(f
            .store
            .try_acquire_authority(&[
                AuthorityScope::identity(&identity, AuthorityMode::Write).unwrap()
            ])
            .is_err());
    }
    drop(read);
    for key in &f.keys {
        let identity = f.store.revalidate(key).unwrap().identity_id;
        drop(
            f.store
                .try_acquire_authority(&[
                    AuthorityScope::identity(&identity, AuthorityMode::Write).unwrap()
                ])
                .unwrap(),
        );
    }
    drop(
        f.store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
            ])
            .unwrap(),
    );
}

#[test]
fn private_call_current_authority_is_rechecked_before_every_allocation_and_signal_interval() {
    for fault in 0..6 {
        let (f, parent, policy, reservation, initial) = prepared();
        let signal = signaling(&f, &initial);
        let read = f.store.initial_telephone_signaling_read(&signal).unwrap();
        assert!(read.current());
        drop(read);
        match fault {
            0 => faults::revoke(&f, &f.keys[0]),
            1 => faults::revoke(&f, &policy.endpoint_credential_id),
            2 => faults::clear_operations(&f, &policy.route_credential_id),
            3 => faults::endpoint(&f, &policy),
            4 => faults::remove(&f, 1),
            _ => faults::cancel(&f, &parent),
        }
        assert!(
            f.store.initial_telephone_signaling_read(&signal).is_err(),
            "fault {fault}"
        );
        assert!(
            f.store
                .prepare_private_initial_telephone(&reservation)
                .is_err(),
            "fault {fault}"
        );
        let child = proof(&f.store, parent.record_id());
        assert_eq!(child.start.record, initial.record_id());
        assert_eq!(child.actions.len(), 4);
        assert!(child.closure.is_none());
    }
}

#[test]
fn private_call_intent_cannot_retire_through_unused_metadata_cleanup_or_redial_after_abandon() {
    let (f, _, _, reservation, initial) = prepared();
    assert!(f
        .store
        .retire_unused_sip_consultation_reservation(&reservation)
        .is_err());
    faults::revoke(&f, &f.keys[0]);
    for _ in 0..2 {
        f.store
            .abandon_initial_telephone_unstarted(&initial)
            .unwrap();
    }
    let slot = crate::transitions::private_execution::sip::issued_by_owner(
        &f.store.require_runtime_owner().unwrap(),
        initial.connection_id(),
        f.store.runtime_epoch(),
    )
    .unwrap()
    .unwrap();
    assert_eq!((slot.state.as_str(), slot.generation), ("retired", 2));
    assert!(f
        .store
        .prepare_private_initial_telephone(&reservation)
        .is_err());
    assert!(f
        .store
        .begin_initial_telephone_allocation(&initial)
        .is_err());
    let child = proof(&f.store, initial.source().parent.record_id());
    assert_eq!(child.start.record, initial.record_id());
    assert!(matches!(
        child.actions.as_slice(),
        [ChildAction::Prepare(_), ChildAction::Abandon]
    ));
    assert!(child.retired && child.effect_state.is_none());
}

#[test]
fn private_call_captured_answer_cannot_take_public_acceptance_or_publish_ready_media() {
    let (f, _, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let receipts = f.count("operation_control_receipts");
    let capture = signal.capture_answer(signal.sip_call_id(), "PCMU").unwrap();
    for _ in 0..2 {
        let result = f.store.record_initial_telephone_answer(&capture).unwrap();
        assert!(result.media.is_none());
        assert_eq!(result.problem.as_deref(), Some("private-context-required"));
    }
    assert_eq!(f.count("operation_control_receipts"), receipts);
    let child = proof(&f.store, initial.source().parent.record_id());
    assert!(!child.accepted && child.connected.is_none() && child.notices.is_empty());
    assert!(matches!(
        child.actions.last(),
        Some(ChildAction::Answer {
            accepted: false,
            ..
        })
    ));
    assert_eq!(child.state, State::Unknown);
    let slot = crate::transitions::private_execution::sip::issued_by_owner(
        &f.store.require_runtime_owner().unwrap(),
        initial.connection_id(),
        f.store.runtime_epoch(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(slot.state, "unknown");
    assert!(!slot.retained && slot.runtime.is_none());
}

#[test]
fn private_call_child_parent_and_original_policy_are_immutable() {
    let (f, parent, policy, _, initial) = prepared();
    let receipt = proof(&f.store, parent.record_id());
    let start = (*receipt.start).clone();
    let admissible = |v| {
        permits(
            &f.store,
            parent.record_id(),
            ChildAction::Prepare(Box::new(v)),
        )
    };
    assert!(admissible(start.clone()));
    let mut wrong = start.clone();
    wrong.policy.sip_authority = "127.0.0.1:7001".into();
    assert!(!admissible(wrong));
    let mut wrong = start.clone();
    if let InitialTelephoneParent::Consultation { record_id, .. } = &mut wrong.source.parent {
        *record_id = "another-root".into();
    }
    assert!(!admissible(wrong));
    assert_eq!(start.policy, policy);
    assert_eq!(start.source.parent.record_id(), parent.record_id());
    assert_eq!(start.record, initial.record_id());
}

#[test]
fn private_call_prepare_refuses_claimed_root_and_receipt_capacity_without_partial_intent() {
    for capacity in [false, true] {
        let (mut f, parent, policy) = fixture();
        let reservation = f
            .store
            .reserve_sip_consultation_leg(&parent, policy)
            .unwrap();
        if capacity {
            f.store.limits.operation_receipts = 0;
        } else {
            faults::claim(&f, &parent);
        }
        let before = counts(&f);
        assert!(f
            .store
            .prepare_private_initial_telephone(&reservation)
            .is_err());
        let slot = crate::transitions::private_execution::sip::reservation::slot(
            &f.store.connection().unwrap(),
            parent.record_id(),
        )
        .unwrap();
        assert!(
            matches!(slot,crate::transitions::private_execution::sip::reservation::Slot::Issued(s) if !s.linked && !s.discarded)
        );
        assert_eq!(counts(&f), before);
    }
}

#[test]
fn private_call_pending_allocation_prevents_false_parent_failure_until_owned_cleanup() {
    let (f, parent, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    assert!(!f
        .store
        .fail_native_consultation_initialization(&parent, "private-call-refused")
        .unwrap());
    let command = connect_protocol::transitions::TransitionCommand {
        operation_id: parent.request().operation_id.clone(),
        conversation_id: parent.request().conversation_id.clone(),
        session_id: parent.request().session_id.clone(),
        connection_id: parent.request().connection_id.clone(),
        expected_revision: parent.request().expected_revision,
        intent: parent.request().intent.clone(),
        payload_extensions: parent.request().payload_extensions.clone(),
    };
    assert!(!f
        .store
        .fail_native_consultation_preflight(parent.record_id(), &command, "forbidden")
        .unwrap());
    assert!(f
        .store
        .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(false))
        .is_err());
    assert!(!f
        .store
        .fail_native_consultation_initialization(&parent, "private-call-refused")
        .unwrap());
    faults::revoke(&f, &f.keys[0]);
    for _ in 0..2 {
        f.store
            .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
            .unwrap();
    }
    assert!(f
        .store
        .fail_native_consultation_initialization(&parent, "private-call-refused")
        .unwrap());
    let root = roots::row(&f.store.connection().unwrap(), parent.record_id(), false)
        .unwrap()
        .unwrap();
    assert_eq!(root.record.state, State::Failed);
    let child = proof(&f.store, parent.record_id());
    assert_eq!(child.start.record, initial.record_id());
    assert!(matches!(
        child.actions.as_slice(),
        [
            ChildAction::Prepare(_),
            ChildAction::Allocate(_),
            ChildAction::Allocated(..),
            ChildAction::Signal(_),
            ChildAction::Retire(_)
        ]
    ));
    assert_eq!(child.effect_state, Some(json!("unknown")));
    assert_eq!(
        child.closure.unwrap()["runtime_connection_id"],
        "controlled-private-core"
    );
}

#[test]
fn private_call_parent_cancel_preserves_unknown_child_custody_and_refuses_further_io() {
    let (f, parent, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    f.store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "cancel-private-call-root".into(),
                target_operation_id: parent.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let root = roots::row(&f.store.connection().unwrap(), parent.record_id(), false)
        .unwrap()
        .unwrap();
    assert_eq!(root.record.state, State::Unknown);
    assert!(root.record.cancel_requested);
    let child = proof(&f.store, parent.record_id());
    assert!(!child.retired && child.closure.is_none());
    assert!(f.store.initial_telephone_signaling_read(&signal).is_err());
    f.store
        .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
        .unwrap();
}

#[test]
fn private_call_parent_recovery_preserves_pending_custody_without_synthetic_completion() {
    let (f, parent, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    let before = proof(&f.store, parent.record_id());
    assert_eq!(before.effect_state, Some(json!("submitting")));
    let next = f.restart();
    let _ = next.store.recover_transition_work(100).unwrap();
    let root = roots::row(&next.store.connection().unwrap(), parent.record_id(), false)
        .unwrap()
        .unwrap();
    assert_eq!(root.record.state, State::Unknown);
    assert!(next
        .store
        .initial_telephone_signaling_read(&signal)
        .is_err());
    let child = proof(&next.store, parent.record_id());
    assert_eq!(child.start.record, initial.record_id());
    assert_eq!(child.state, State::Unknown);
    assert_eq!(child.effect_state, Some(json!("unknown")));
    assert!(!child.retired && child.closure.is_none());
    assert_eq!(child.actions.len(), before.actions.len() + 1);
    assert!(matches!(child.actions.last(), Some(ChildAction::Fence)));
}

#[test]
fn private_call_sql_parent_binding_refuses_forged_audience_epoch_and_endpoint() {
    let (f, _, _, _, initial) = prepared();
    let id = initial.source().parent.record_id();
    let receipt = proof(&f.store, id);
    let valid = |start| permits(&f.store, id, ChildAction::Prepare(Box::new(start)));
    assert!(valid((*receipt.start).clone()));
    let original = serde_json::to_value(initial.source()).unwrap();
    for fault in 0..7 {
        let mut wrong = original.clone();
        match fault {
            0 => wrong["parent"]["kind"] = json!("invitation"),
            1 => wrong["audience"][0]["participant_id"] = json!(f.pids[1]),
            2 => wrong["audience"][1] = wrong["audience"][0].clone(),
            3 => wrong["audience"][0]["membership_epoch"] = json!(2),
            4 => wrong["endpoint_revision"] = json!(999),
            5 => wrong["session_id"] = json!("other-session"),
            _ => wrong["device_id"] = json!("foreign-device"),
        }
        let mut start = (*receipt.start).clone();
        match serde_json::from_value(wrong) {
            Ok(source) => {
                start.source = source;
                assert!(!valid(start), "fault {fault}");
            }
            Err(_) => assert_eq!(fault, 0, "only a malformed invitation can fail decoding"),
        }
    }
    assert_eq!(proof(&f.store, id).actions.len(), 1);
}

#[test]
fn private_call_pending_child_is_excluded_from_terminal_parent_purge_selection() {
    let (f, parent, _, _, initial) = prepared();
    let signal = signaling(&f, &initial);
    // A pending signed call forbids manufacturing a terminal parent.
    // Exercise the terminal decision and then retention on the actual
    // unresolved original, including its complete intent.
    assert!(!f
        .store
        .fail_native_consultation_initialization(&parent, "private-call-refused")
        .unwrap());
    faults::cancel(&f, &parent);
    let before = proof(&f.store, parent.record_id());
    assert_eq!(f.store.purge_transition_results(100).unwrap(), 0);
    let c = f.store.connection().unwrap();
    let root = roots::row(&c, parent.record_id(), false).unwrap().unwrap();
    assert_eq!(root.record.state, State::Unknown);
    assert!(!root.tombstoned);
    assert!(roots::admission(&c, parent.record_id()).unwrap().is_some());
    drop(c);
    let after = proof(&f.store, parent.record_id());
    assert_eq!(before.last_sequence, after.last_sequence);
    assert!(!after.retired && after.closure.is_none());
    f.store
        .settle_initial_telephone_cleanup(&signal, &ControlledAbsent(true))
        .unwrap();
}
