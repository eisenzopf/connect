//! Controlled Store captures only. These tests perform no SIP or Core IO.
use super::*;
use crate::{NativeReplacementPrepared, TelephoneReplacementAllocated};
use connect_protocol::transitions::{EffectState, OperationState};
use std::sync::Arc;

fn prepared(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[Arc<crate::NativeMediaOrigin>],
) -> Arc<NativeReplacementPrepared> {
    let lease = prepare(f, origin, sources, &policy()).unwrap().unwrap();
    let expected = lease.plan().unwrap()["expected_preparation"].clone();
    let read = f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_replacement_preparation(&lease, read)
        .unwrap();
    drop(read);
    let captured = Arc::new(attempt.prepared(expected).unwrap());
    f.store
        .record_native_replacement_prepared(&captured)
        .unwrap();
    captured
}
fn allocated(
    f: &Fixture,
    prepared: &NativeReplacementPrepared,
    key: &str,
) -> Arc<TelephoneReplacementAllocated> {
    let read = f
        .store
        .telephone_replacement_allocation_read(prepared, key, &policy())
        .unwrap();
    let original_cutoff = read.expires_at();
    drop(read);
    // Same pre-reservation contract as the real owner: a retryable admission
    // miss has no returned attempt. Never renew the original cutoff or retry
    // after custody exists, and never swallow a permanent refusal.
    let attempt = loop {
        let admitted = f
            .store
            .telephone_replacement_allocation_read(prepared, key, &policy())
            .and_then(|mut read| {
                read.limit(original_cutoff)?;
                f.store.begin_telephone_replacement_allocation(read)
            });
        match admitted {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "authority-busy" | "storage-unavailable"
                ) && crate::now() < original_cutoff =>
            {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            other => break other.unwrap(),
        }
    };
    let captured = Arc::new(allocation_capture(&attempt, "controlled-call@loopback").unwrap());
    f.store
        .record_telephone_replacement_allocated(&captured)
        .unwrap();
    captured
}
// Controlled snapshots only; production must populate these fields from the
// actual Core allocation and SIP context, never from this expected-value helper.
fn allocation_capture(
    attempt: &Arc<crate::TelephoneReplacementAttempt>,
    call_id: &str,
) -> Result<TelephoneReplacementAllocated> {
    let mut observation = attempt.expected_observation().clone();
    observation["call_reference"] = json!({"kind":"sip.call-id","value":call_id});
    attempt.allocated(observation)
}
fn caller(f: &Fixture, origin: &NativeReplacementOrigin) -> String {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT credential_id FROM native_replacements WHERE operation_record_id=?1",
            [origin.record_id()],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn telephone_runtime_current_reader_binds_independent_credential_and_verified_route() {
    let (f, origin, sources, endpoint, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let before = f.count("operation_effects");
    assert!(f
        .store
        .telephone_replacement_allocation_read(&p, &caller(&f, &origin), &policy())
        .is_err());
    let mut changed = policy();
    changed.confirmation_digits = "99".into();
    assert!(f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &changed)
        .is_err());
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    assert!(read.current());
    assert_eq!(read.route_actor().credential_id, route_key);
    assert_ne!(
        read.route_actor().identity_id,
        read.target_member().identity_id
    );
    assert_eq!(read.source().context().target_endpoint_id, endpoint);
    assert_eq!(
        read.destination().unwrap(),
        "sip:+14155550123@carrier.example:5060"
    );
    assert!(read.expires_at() <= crate::now() + 5);
    assert_eq!(f.count("operation_effects"), before);
    assert_eq!(f.count("sip_legs"), 0);
    assert!(format!("{read:?}").contains("redacted"));
}

#[test]
fn telephone_runtime_allocation_must_be_recorded_before_once_only_submission() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let connections = f.count("connections");
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    let allocated = Arc::new(allocation_capture(&attempt, "controlled-call@loopback").unwrap());
    assert!(f
        .store
        .telephone_replacement_submission_read(allocated.clone())
        .is_err());
    let record = f
        .store
        .record_telephone_replacement_allocated(&allocated)
        .unwrap();
    assert_eq!(record.state, OperationState::Preparing);
    assert_eq!(
        f.store
            .record_telephone_replacement_allocated(&allocated)
            .unwrap()
            .revision,
        record.revision
    );
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    assert_eq!(
        f.store
            .begin_telephone_replacement_allocation(read)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    let read = f
        .store
        .telephone_replacement_submission_read(allocated.clone())
        .unwrap();
    let submission_cutoff = read.expires_at();
    let submission = f
        .store
        .begin_telephone_replacement_submission(read)
        .unwrap();
    let read = f
        .store
        .telephone_replacement_submission_begun_read(submission.clone())
        .unwrap();
    assert!(read.current());
    assert!(read.expires_at() <= submission_cutoff);
    drop(read);
    let correlation: String = f.store.connection().unwrap().query_row(
        "SELECT e.correlation_key FROM operation_effects e JOIN native_replacement_steps s ON s.effect_id=e.id WHERE s.operation_record_id=?1 AND s.phase='start'",[origin.record_id()],|r|r.get(0)).unwrap();
    assert_eq!(correlation, allocated.call_id());
    let mut wrong = submission.expected_observation().clone();
    wrong["call_reference"]["value"] = json!("another-call@loopback");
    assert!(submission.submitted(wrong).is_err());
    let captured = submission
        .submitted(submission.expected_observation().clone())
        .unwrap();
    assert_eq!(captured.call_id(), allocated.call_id());
    let record = f
        .store
        .record_telephone_replacement_submitted(&captured)
        .unwrap();
    assert_eq!(record.state, OperationState::Preparing);
    assert!(
        record.result.is_none(),
        "submission cannot publish a replacement"
    );
    assert_eq!(
        f.store
            .record_telephone_replacement_submitted(&captured)
            .unwrap()
            .revision,
        record.revision
    );
    let read = f
        .store
        .telephone_replacement_submission_read(allocated)
        .unwrap();
    assert_eq!(
        f.store
            .begin_telephone_replacement_submission(read)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(f.count("native_replacement_steps"), 3);
    assert_eq!(f.count("connections"), connections);
    assert_eq!(f.count("sip_legs"), 0);
}

#[test]
fn telephone_runtime_unknown_allocation_can_record_late_knowledge_but_never_redial() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    let uncertain = attempt.uncertain();
    let unknown = f
        .store
        .record_telephone_replacement_uncertain(&uncertain)
        .unwrap();
    assert_eq!(unknown.state, OperationState::Unknown);
    assert_eq!(
        f.store
            .record_telephone_replacement_uncertain(&uncertain)
            .unwrap()
            .revision,
        unknown.revision
    );
    let late = Arc::new(allocation_capture(&attempt, "late-controlled-call@loopback").unwrap());
    let record = f
        .store
        .record_telephone_replacement_allocated(&late)
        .unwrap();
    assert_eq!(record.state, OperationState::Unknown);
    assert!(record
        .effects
        .iter()
        .all(|e| e.state == EffectState::Confirmed));
    assert!(f.store.telephone_replacement_submission_read(late).is_err());
    assert!(f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .is_err());
    let changed = allocation_capture(&attempt, "different-call@loopback").unwrap();
    assert!(f
        .store
        .record_telephone_replacement_allocated(&changed)
        .is_err());
    assert_eq!(f.count("native_replacement_steps"), 2);
    assert!(f
        .store
        .claim_transition(&caller(&f, &origin), &origin.request().operation_id, 30)
        .unwrap()
        .is_none());
}

#[test]
fn telephone_runtime_unknown_submission_keeps_call_id_and_never_restores_root_state() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let a = allocated(&f, &p, &route_key);
    let read = f
        .store
        .telephone_replacement_submission_read(a.clone())
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_submission(read)
        .unwrap();
    let uncertain = attempt.uncertain();
    assert_eq!(
        f.store
            .record_telephone_replacement_uncertain(&uncertain)
            .unwrap()
            .state,
        OperationState::Unknown
    );
    let receipt = attempt
        .submitted(attempt.expected_observation().clone())
        .unwrap();
    let record = f
        .store
        .record_telephone_replacement_submitted(&receipt)
        .unwrap();
    assert_eq!(record.state, OperationState::Unknown);
    assert!(record.result.is_none());
    assert_eq!(receipt.call_id(), "controlled-call@loopback");
    assert!(f.store.telephone_replacement_submission_read(a).is_err());
    assert!(f
        .store
        .record_telephone_replacement_uncertain(&uncertain)
        .is_err());
    assert_eq!(f.count("native_replacement_steps"), 3);
    assert_eq!(f.count("sip_legs"), 0);
    assert_eq!(record.operation_id, origin.request().operation_id);
}

#[test]
fn telephone_runtime_current_route_fence_blocks_revocation_and_requires_fresh_authority() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    let scope = crate::AuthorityScope::identity(
        &read.route_actor().identity_id,
        crate::AuthorityMode::Write,
    )
    .unwrap();
    assert!(f
        .store
        .try_acquire_authority(std::slice::from_ref(&scope))
        .is_err());
    drop(read);
    let writer = f.store.try_acquire_authority(&[scope]).unwrap();
    assert!(f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .is_err());
    drop(writer);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &route_key).unwrap();
    assert!(f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .is_err());
    assert_eq!(f.count("native_replacement_steps"), 1);
}

#[test]
fn telephone_runtime_revocation_after_allocation_cannot_erase_capture_or_authorize_submission() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    let receipt =
        Arc::new(allocation_capture(&attempt, "captured-before-revocation@loopback").unwrap());
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &route_key)
        .unwrap();
    let record = f
        .store
        .record_telephone_replacement_allocated(&receipt)
        .unwrap();
    assert_eq!(record.state, OperationState::Preparing);
    assert!(f
        .store
        .telephone_replacement_submission_read(receipt)
        .is_err());
    assert_eq!(f.count("native_replacement_steps"), 2);
}

#[test]
fn telephone_runtime_cancelled_root_records_known_allocation_without_revival() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    let receipt =
        Arc::new(allocation_capture(&attempt, "captured-before-cancel@loopback").unwrap());
    f.store
        .execute_operation_action(
            &caller(&f, &origin),
            OperationAction::Cancel {
                operation_id: "cancel-telephone".into(),
                target_operation_id: origin.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let cancelled = f
        .store
        .execute_operation_action(
            &caller(&f, &origin),
            OperationAction::Get {
                operation_id: origin.request().operation_id.clone(),
            },
        )
        .unwrap();
    assert_eq!(cancelled.state, OperationState::Unknown);
    let record = f
        .store
        .record_telephone_replacement_allocated(&receipt)
        .unwrap();
    assert_eq!(record.state, cancelled.state);
    assert!(record.cancel_requested);
    assert!(f
        .store
        .telephone_replacement_submission_read(receipt)
        .is_err());
    assert_eq!(f.count("native_replacement_steps"), 2);
}

#[test]
fn telephone_runtime_submission_restart_keeps_exact_correlation_and_no_second_attempt() {
    for captured in [false, true] {
        let (f, origin, sources, _, route_key) = setup_runtime(true);
        let p = prepared(&f, &origin, &sources);
        let a = allocated(&f, &p, &route_key);
        let read = f
            .store
            .telephone_replacement_submission_read(a.clone())
            .unwrap();
        let attempt = f
            .store
            .begin_telephone_replacement_submission(read)
            .unwrap();
        let receipt = attempt
            .submitted(attempt.expected_observation().clone())
            .unwrap();
        if captured {
            f.store
                .record_telephone_replacement_submitted(&receipt)
                .unwrap();
        }
        let key = caller(&f, &origin);
        let path = f.store.path().to_path_buf();
        let Fixture { _dir, store, .. } = f;
        drop(store);
        let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        assert!(successor
            .telephone_replacement_submission_write_read(attempt.clone())
            .is_err());
        let record = successor
            .execute_operation_action(
                &key,
                OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap();
        assert_eq!(record.state, OperationState::Unknown);
        assert_eq!(record.effects.len(), 3);
        assert!(record.effects.iter().all(|e| e.attempt == 1));
        assert!(successor.telephone_replacement_submission_read(a).is_err());
        assert!(successor
            .record_telephone_replacement_submitted(&receipt)
            .is_err());
        assert!(successor
            .claim_transition(&key, &origin.request().operation_id, 30)
            .unwrap()
            .is_none());
        let (correlation,count): (String,u64) = successor.connection().unwrap().query_row(
            "SELECT e.correlation_key,(SELECT COUNT(*) FROM native_replacement_steps) FROM operation_effects e JOIN native_replacement_steps s ON s.effect_id=e.id WHERE s.operation_record_id=?1 AND s.phase='start'",[origin.record_id()],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!(correlation, "controlled-call@loopback");
        assert_eq!(count, 3);
        drop(sources);
        drop(successor);
        drop(_dir);
    }
}

#[test]
fn telephone_runtime_wrong_phase_and_call_reference_cannot_create_a_new_effect() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    assert!(f
        .store
        .begin_telephone_replacement_submission(read)
        .is_err());
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &route_key, &policy())
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    assert!(allocation_capture(&attempt, "bad\r\nCall-ID").is_err());
    assert!(attempt
        .submitted(attempt.expected_observation().clone())
        .is_err());
    let mut wrong = attempt.expected_observation().clone();
    wrong["call_reference"] = json!({"kind":"sip.call-id","value":"controlled-call@loopback"});
    wrong["candidate"] = json!("foreign-core-binding");
    assert!(attempt.allocated(wrong).is_err());
    let mut invented_readiness = attempt.expected_observation().clone();
    invented_readiness["call_reference"] =
        json!({"kind":"sip.call-id","value":"controlled-call@loopback"});
    invented_readiness["media_ready"] = json!(true);
    assert!(attempt.allocated(invented_readiness).is_err());

    let receipt = allocation_capture(&attempt, "controlled-call@loopback").unwrap();
    assert!(!format!("{attempt:?} {receipt:?}").contains("controlled-call"));
    f.store
        .record_telephone_replacement_allocated(&receipt)
        .unwrap();
    assert_eq!(f.count("native_replacement_steps"), 2);
}

#[test]
fn telephone_runtime_expired_route_interval_refuses_begin_without_an_effect() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let owner = f.store.revalidate(&route_key).unwrap().identity_id;
    let short = f
        .store
        .issue(&owner, Scope::operator(), crate::now() + 2)
        .unwrap()
        .id;
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &short, &policy())
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2100));
    assert!(!read.current());
    assert!(f
        .store
        .begin_telephone_replacement_allocation(read)
        .is_err());
    assert_eq!(f.count("native_replacement_steps"), 1);
}

#[test]
fn telephone_runtime_route_credential_requires_its_own_dial_and_recipient_permissions() {
    let (f, origin, sources, _, route_key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let owner = f.store.revalidate(&route_key).unwrap().identity_id;
    for denied in ["dial", "recipients"] {
        let mut scope = Scope::operator();
        if denied == "dial" {
            scope.operations = vec!["session_get".into()];
        } else {
            scope.recipients.clear();
        }
        let key = f.store.issue(&owner, scope, crate::now() + 600).unwrap().id;
        assert!(
            f.store
                .telephone_replacement_allocation_read(&p, &key, &policy())
                .is_err(),
            "{denied}"
        );
    }
    assert_eq!(f.count("native_replacement_steps"), 1);
}

#[test]
fn telephone_runtime_current_endpoint_and_operator_are_required_after_allocation() {
    for revoked in ["endpoint", "operator"] {
        let (f, origin, sources, endpoint, route_key) = setup_runtime(true);
        let p = prepared(&f, &origin, &sources);
        let read = f
            .store
            .telephone_replacement_allocation_read(&p, &route_key, &policy())
            .unwrap();
        let attempt = f
            .store
            .begin_telephone_replacement_allocation(read)
            .unwrap();
        let receipt =
            Arc::new(allocation_capture(&attempt, "known-before-current-loss@loopback").unwrap());
        if revoked == "endpoint" {
            f.store
                .execute_provisioning(
                    &f.admin,
                    ProvisioningCommand::RevokeEndpoint {
                        operation_id: "revoke-telephone-target".into(),
                        endpoint_id: endpoint,
                        expected_revision: 1,
                    },
                )
                .unwrap();
        } else {
            f.store
                .revoke(&f.store.revalidate(&f.admin).unwrap(), &caller(&f, &origin))
                .unwrap();
        }
        let record = f
            .store
            .record_telephone_replacement_allocated(&receipt)
            .unwrap();
        assert!(record.result.is_none());
        assert!(
            f.store
                .telephone_replacement_submission_read(receipt)
                .is_err(),
            "{revoked}"
        );
        assert_eq!(f.count("native_replacement_steps"), 2);
    }
}

fn submission_attempt(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[Arc<crate::NativeMediaOrigin>],
    key: &str,
) -> Arc<crate::TelephoneReplacementAttempt> {
    let p = prepared(f, origin, sources);
    let captured = allocated(f, &p, key);
    let read = f
        .store
        .telephone_replacement_submission_read(captured)
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_submission(read)
        .unwrap();
    attempt
}

#[test]
fn telephone_runtime_each_physical_write_reacquires_exact_begun_submission_authority() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&p, &key, &policy())
        .unwrap();
    let allocation = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    assert!(f
        .store
        .telephone_replacement_submission_write_read(allocation.clone())
        .is_err());
    let captured = Arc::new(allocation_capture(&allocation, "write-bound@loopback").unwrap());
    f.store
        .record_telephone_replacement_allocated(&captured)
        .unwrap();
    let read = f
        .store
        .telephone_replacement_submission_read(captured)
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_submission(read)
        .unwrap();
    let write = f
        .store
        .telephone_replacement_submission_write_read(attempt.clone())
        .unwrap();
    assert!(write.current());
    assert_eq!(write.call_id(), "write-bound@loopback");
    assert_eq!(
        write.destination().unwrap(),
        "sip:+14155550123@carrier.example:5060"
    );
    assert!(write.expires_at() <= crate::now() + 5);
    assert_eq!(write.route_actor().credential_id, key);
    assert_ne!(
        write.route_actor().identity_id,
        write.target_member().identity_id
    );
    let scope = crate::AuthorityScope::identity(
        &write.route_actor().identity_id,
        crate::AuthorityMode::Write,
    )
    .unwrap();
    assert!(f.store.try_acquire_authority(&[scope.clone()]).is_err());
    drop(write);
    let writer = f.store.try_acquire_authority(&[scope]).unwrap();
    assert!(f
        .store
        .telephone_replacement_submission_write_read(attempt.clone())
        .is_err());
    drop(writer);
    assert!(f
        .store
        .telephone_replacement_submission_write_read(attempt.clone())
        .unwrap()
        .current());
    assert!(f.store.connection().unwrap().execute("UPDATE operation_effects SET correlation_key='foreign-call' WHERE id IN (SELECT effect_id FROM native_replacement_steps WHERE operation_record_id=?1 AND phase='start')", [origin.record_id()]).is_err(), "durable Call-ID correlation must remain immutable");
    assert!(f
        .store
        .telephone_replacement_submission_write_read(attempt)
        .unwrap()
        .current());
    assert_eq!(f.count("sip_legs"), 0);
}

#[test]
fn telephone_runtime_terminal_or_uncertain_submission_cannot_lend_another_write_interval() {
    for mode in ["known", "unknown", "cancelled"] {
        let (f, origin, sources, _, key) = setup_runtime(true);
        let attempt = submission_attempt(&f, &origin, &sources, &key);
        assert!(f
            .store
            .telephone_replacement_submission_write_read(attempt.clone())
            .unwrap()
            .current());
        let receipt = attempt
            .submitted(attempt.expected_observation().clone())
            .unwrap();
        if mode == "unknown" {
            f.store
                .record_telephone_replacement_uncertain(&attempt.uncertain())
                .unwrap();
        } else if mode == "cancelled" {
            f.store
                .execute_operation_action(
                    &caller(&f, &origin),
                    OperationAction::Cancel {
                        operation_id: "cancel-write-interval".into(),
                        target_operation_id: origin.request().operation_id.clone(),
                        reason: None,
                    },
                )
                .unwrap();
        } else {
            f.store
                .record_telephone_replacement_submitted(&receipt)
                .unwrap();
        }
        assert!(f
            .store
            .telephone_replacement_submission_write_read(attempt.clone())
            .is_err());
        // Late factual knowledge does not grant a retry or restore unknown state.
        let record = f
            .store
            .record_telephone_replacement_submitted(&receipt)
            .unwrap();
        if mode != "known" {
            assert_eq!(record.state, OperationState::Unknown);
        }
        if mode == "cancelled" {
            assert!(record.cancel_requested);
        }
        assert!(f
            .store
            .telephone_replacement_submission_write_read(attempt)
            .is_err());
        assert_eq!(f.count("native_replacement_steps"), 3);
        assert_eq!(f.count("sip_legs"), 0);
    }
}

#[test]
fn telephone_runtime_new_write_interval_refuses_revoked_route_credential() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let attempt = submission_attempt(&f, &origin, &sources, &key);
    assert!(f
        .store
        .telephone_replacement_submission_write_read(attempt.clone())
        .unwrap()
        .current());
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &key).unwrap();
    assert!(f
        .store
        .telephone_replacement_submission_write_read(attempt)
        .is_err());
}

#[test]
fn telephone_preparation_unstarted_refusal_settles_exact_reservation_without_core_or_callback() {
    let (f, origin, sources, _, _) = setup_runtime(true);
    let lease = prepare(&f, &origin, &sources, &policy()).unwrap().unwrap();
    let before = f.count("connections");
    assert!(f
        .store
        .abort_native_replacement_preparation(&lease, "unrecognized")
        .is_err());
    let record = f
        .store
        .abort_native_replacement_preparation(&lease, "forbidden")
        .unwrap();
    assert_eq!(record.state, OperationState::Failed);
    assert!(record.result.is_none());
    assert_eq!(record.effects.len(), 1);
    assert_eq!(record.effects[0].attempt, 0);
    assert_eq!(record.effects[0].state, EffectState::Failed);
    assert_eq!(
        f.store
            .abort_native_replacement_preparation(&lease, "forbidden")
            .unwrap()
            .state,
        OperationState::Failed
    );
    assert!(f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .is_err());
    assert_eq!(f.count("connections"), before);
    assert_eq!(f.count("sip_legs"), 0);
}

#[test]
fn telephone_preparation_begun_attempt_cannot_be_reclassified_as_unstarted_or_begun_twice() {
    let (f, origin, sources, _, _) = setup_runtime(true);
    let lease = prepare(&f, &origin, &sources, &policy()).unwrap().unwrap();
    let expected = lease.plan().unwrap()["expected_preparation"].clone();
    let read = f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_replacement_preparation(&lease, read)
        .unwrap();
    drop(read);
    assert_eq!(
        f.store
            .abort_native_replacement_preparation(&lease, "forbidden")
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    let read = f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .unwrap();
    assert_eq!(
        f.store
            .begin_native_replacement_preparation(&lease, read)
            .err()
            .unwrap()
            .code,
        "reconciliation-required"
    );
    let receipt = attempt.prepared(expected).unwrap();
    let record = f
        .store
        .record_native_replacement_prepared(&receipt)
        .unwrap();
    assert_eq!(record.state, OperationState::Preparing);
    assert_eq!(record.effects[0].state, EffectState::Confirmed);
    assert_eq!(record.effects[0].attempt, 1);
    assert_eq!(f.count("sip_legs"), 0);
}

#[test]
fn telephone_runtime_start_control_waits_for_sql_but_releases_authority_before_ring() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let attempt = submission_attempt(&f, &origin, &sources, &key);
    let sql = f.store.connection().unwrap();
    assert_eq!(
        f.store
            .telephone_replacement_submission_write_read(attempt.clone())
            .unwrap_err()
            .code,
        "authority-busy"
    );
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel();
        let store = &f.store;
        let attempt = attempt.clone();
        scope.spawn(move || {
            tx.send(store.telephone_replacement_submission_control_read(attempt))
                .unwrap()
        });
        assert!(rx
            .recv_timeout(std::time::Duration::from_millis(50))
            .is_err());
        drop(sql);
        let read = rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert!(read.current());
        assert_eq!(read.call_id(), "controlled-call@loopback");
        drop(read);
    });
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &key)
        .unwrap();
    assert!(f
        .store
        .telephone_replacement_submission_control_read(attempt.clone())
        .is_err());
    assert!(f
        .store
        .telephone_replacement_submission_write_read(attempt)
        .is_err());
    assert_eq!(f.count("native_replacement_steps"), 3);
    assert_eq!(f.count("sip_legs"), 0);
}

mod media;

#[test]
fn telephone_begin_excludes_same_record_while_incumbent_media_remains_current() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let prepared = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&prepared, &key, &policy())
        .unwrap();
    let alias = f.store.try_native_media_read(&sources[1], None).unwrap();
    let record =
        crate::AuthorityScope::record(origin.record_id(), crate::AuthorityMode::Read).unwrap();
    let original_record = f.store.try_acquire_authority(&[record]).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .begin_telephone_replacement_allocation(read)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert!(alias.current());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(original_record);
    let read = f
        .store
        .telephone_replacement_allocation_read(&prepared, &key, &policy())
        .unwrap();
    let original_cutoff = read.expires_at();
    let attempt = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    // No writer survived the return or entered the IO grant: ordinary media
    // remains available and the original attempt separately reacquires a Read.
    assert!(f
        .store
        .try_native_media_read(&sources[1], None)
        .unwrap()
        .current());
    let read = f
        .store
        .telephone_replacement_allocation_begun_read(attempt.clone())
        .unwrap();
    assert!(read.current());
    assert!(read.expires_at() <= original_cutoff);
    let captured = allocation_capture(&attempt, "writer-drain@loopback").unwrap();
    let before_record = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .record_telephone_replacement_allocated(&captured)
            .unwrap_err()
            .code,
        "authority-busy",
        "historical phase mutation must drain the active original IO read"
    );
    assert_eq!(
        Store::inspect_snapshot(f.store.path()).unwrap(),
        before_record
    );
    drop(read);
    let first = f
        .store
        .record_telephone_replacement_allocated(&captured)
        .unwrap();
    assert_eq!(
        f.store
            .record_telephone_replacement_allocated(&captured)
            .unwrap(),
        first
    );
    assert!(alias.current());
    assert_eq!(f.count("native_replacement_steps"), 2);
}
#[test]
fn telephone_begun_attempt_survives_fresh_read_contention_without_repeating_begin_or_cutoff() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let prepared = prepared(&f, &origin, &sources);
    let read = f
        .store
        .telephone_replacement_allocation_read(&prepared, &key, &policy())
        .unwrap();
    let original_cutoff = read.expires_at();
    let attempt = f
        .store
        .begin_telephone_replacement_allocation(read)
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let writer = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Write,
        )
        .unwrap()])
        .unwrap();
    assert_eq!(
        f.store
            .telephone_replacement_allocation_begun_read(attempt.clone())
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(writer);
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let fresh = f
        .store
        .telephone_replacement_allocation_begun_read(attempt.clone())
        .unwrap();
    assert!(fresh.current());
    assert!(fresh.expires_at() <= original_cutoff);
    drop(fresh);
    let read = f
        .store
        .telephone_replacement_allocation_read(&prepared, &key, &policy())
        .unwrap();
    assert_eq!(
        f.store
            .begin_telephone_replacement_allocation(read)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(f.count("native_replacement_steps"), 2);
    let unknown = attempt.uncertain();
    assert_eq!(
        f.store
            .record_telephone_replacement_uncertain(&unknown)
            .unwrap()
            .state,
        OperationState::Unknown
    );
    assert!(f
        .store
        .telephone_replacement_allocation_begun_read(attempt)
        .is_err());
    assert_eq!(f.count("sip_legs"), 0);
}

#[test]
fn telephone_begin_retries_original_record_custody_without_draining_media() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let prepared = prepared(&f, &origin, &sources);
    let original = f
        .store
        .telephone_replacement_allocation_read(&prepared, &key, &policy())
        .unwrap();
    let cutoff = original.expires_at();
    drop(original);
    let packet = f.store.try_native_media_read(&sources[1], None).unwrap();
    let record =
        crate::AuthorityScope::record(origin.record_id(), crate::AuthorityMode::Read).unwrap();
    let original_record = f.store.try_acquire_authority(&[record]).unwrap();
    let f = Arc::new(f);
    let worker = f.clone();
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = attempts.clone();
    let (busy_tx, busy_rx) = std::sync::mpsc::channel();
    let task = std::thread::spawn(move || loop {
        calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let result = worker
            .store
            .telephone_replacement_allocation_read(&prepared, &key, &policy())
            .and_then(|mut read| {
                read.limit(cutoff)?;
                worker.store.begin_telephone_replacement_allocation(read)
            });
        match result {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "authority-busy" | "storage-unavailable"
                ) && crate::now() < cutoff =>
            {
                let _ = busy_tx.send(());
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            other => break other,
        }
    });
    let first_busy = busy_rx.recv_timeout(std::time::Duration::from_secs(2));
    let packet_stayed_current = packet.current();
    drop(original_record);
    let attempt = task.join().unwrap();
    assert!(
        first_busy.is_ok(),
        "the same original operation reader must defer its writer"
    );
    assert!(packet_stayed_current);
    let attempt = attempt.unwrap();
    assert!(packet.current());
    assert!(attempts.load(std::sync::atomic::Ordering::Relaxed) >= 2);
    assert_eq!(f.count("native_replacement_steps"), 2);
    assert_eq!(f.count("sip_legs"), 0);
    let read = f
        .store
        .telephone_replacement_allocation_begun_read(attempt)
        .unwrap();
    assert!(read.current());
    assert!(read.expires_at() <= cutoff);
}

#[test]
fn telephone_submission_scopes_preserve_incumbent_and_carrier_reads() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let p = prepared(&f, &origin, &sources);
    let captured = allocated(&f, &p, &key);
    let read = f
        .store
        .telephone_replacement_submission_read(captured.clone())
        .unwrap();
    let until = read.expires_at();
    let route_scope = crate::AuthorityScope::identity(
        &read.route_actor().identity_id,
        crate::AuthorityMode::Read,
    )
    .unwrap();
    let carrier = f
        .store
        .try_acquire_authority(&[route_scope.clone()])
        .unwrap();
    let scene_scope =
        crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    let scene = f
        .store
        .try_acquire_authority(&[scene_scope.clone()])
        .unwrap();
    let record =
        crate::AuthorityScope::record(origin.record_id(), crate::AuthorityMode::Read).unwrap();
    let original_record = f.store.try_acquire_authority(&[record]).unwrap();
    let before = (
        f.count("operation_effects"),
        f.count("native_replacement_steps"),
    );
    let refused = f
        .store
        .begin_telephone_replacement_submission(read)
        .err()
        .expect("only this original Record reader defers the state change");
    assert_eq!(refused.code, "authority-busy");
    assert_eq!(
        before,
        (
            f.count("operation_effects"),
            f.count("native_replacement_steps")
        )
    );
    drop(original_record);
    let mut read = f
        .store
        .telephone_replacement_submission_read(captured.clone())
        .unwrap();
    read.limit(until).unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_submission(read)
        .unwrap();
    // The external carrier is a current dependency, not part of the original
    // metadata mutation footprint; a blanket Read->Write promotion deadlocks.
    assert!(f.store.authority_covers(&carrier, &[route_scope]));
    assert!(f.store.authority_covers(&scene, &[scene_scope.clone()]));
    assert!(
        f.store.try_acquire_authority(&[scene_scope]).is_ok(),
        "returned attempt retains no scene Writer"
    );
    let write = f
        .store
        .telephone_replacement_submission_write_read(attempt.clone())
        .unwrap();
    assert!(write.current());
    drop(write);
    let mut repeated = f
        .store
        .telephone_replacement_submission_read(captured)
        .unwrap();
    repeated.limit(until).unwrap();
    assert_eq!(
        f.store
            .begin_telephone_replacement_submission(repeated)
            .err()
            .expect("original durable submission remains once only")
            .code,
        "reconciliation-required"
    );
    assert_eq!(f.count("operation_effects"), before.0 + 1);
    assert_eq!(f.count("native_replacement_steps"), before.1 + 1);
    drop(carrier);
}

mod control_read;

mod control_chain;
