use super::*;
use connect_protocol::transitions::{OperationRecord, OperationState};

#[test]
fn signed_get_wake_reacquires_original_scope_without_sql_and_rejects_revocation() {
    let f = Fixture::with_scope(600, Scope::operator());
    let original = f
        .store
        .identity_durable_keys(&f.identity)
        .unwrap()
        .keys
        .unwrap();
    assert_eq!(
        f.store.credential_metadata(&f.user).unwrap().durable_keys,
        Some(original)
    );
    let record = OperationRecord {
        operation_id: "waiting".into(),
        record_id: "original".into(),
        command_type: "session.invite".into(),
        conversation_id: Some(f.cid.clone()),
        session_id: Some("s-wait".into()),
        connection_id: None,
        expected_revision: None,
        subscription_record_id: None,
        state: OperationState::Preparing,
        revision: 1,
        expires_at: None,
        created_at: crate::now(),
        updated_at: crate::now(),
        cancel_requested: false,
        result: None,
        problem: None,
        effects: Vec::new(),
        causal_event_ids: Vec::new(),
        custody: None,
        events_omitted: 0,
    };
    let wait = || AuthorityWait::new(Duration::from_secs(1));
    let mut request = f.request.clone();
    request.command = PeerCommand::Operation(PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: record.operation_id.clone(),
        },
        conversation_id: record.conversation_id.clone(),
        session_id: record.session_id.clone(),
        connection_id: None,
    });
    let proof = f
        .store
        .admit_runtime_session_status(&request, &f.identity, &record, &wait())
        .unwrap();
    let alive = proof.retained_custody_probe_for_test();
    let mark = proof.operation_delivery(&record).unwrap();
    let mut wrong = record.clone();
    wrong.session_id = Some("s-other".into());
    assert!(proof.operation_delivery(&wrong).is_err());
    drop(proof);
    assert!(!alive());
    // ALIGN-049. Both signed decisions may observe a settled original under
    // their own verb. Neither proof can be repurposed to target another turn.
    let mut settled = record.clone();
    settled.state = OperationState::Completed;
    for action in [
        OperationAction::Cancel {
            operation_id: "cancel".into(),
            target_operation_id: record.operation_id.clone(),
            reason: None,
        },
        OperationAction::Reconcile {
            operation_id: "reconcile".into(),
            target_operation_id: record.operation_id.clone(),
            outcome: connect_protocol::transitions::ReconcileOutcome::Completed,
            evidence_id: "fact".into(),
            release: None,
        },
    ] {
        let claim = PeerOperationClaim {
            action,
            conversation_id: record.conversation_id.clone(),
            session_id: record.session_id.clone(),
            connection_id: None,
        };
        let mut decision = request.clone();
        decision.command = PeerCommand::Operation(claim.clone());
        assert!(f
            .store
            .admit_runtime_session_status(&decision, &f.identity, &record, &wait())
            .is_err());
        let held = f
            .store
            .admit_runtime_session_status(&decision, &f.identity, &settled, &wait())
            .unwrap();
        let credential = decision.credentials.last().unwrap();
        assert!(f
            .store
            .admit_settled_session_decision(credential, &claim, &f.cid, "s-wait", Some(&held))
            .is_ok());
        let mut wrong = claim.clone();
        wrong.session_id = Some("s-other".into());
        assert!(f
            .store
            .admit_settled_session_decision(credential, &wrong, &f.cid, "s-wait", Some(&held))
            .is_err());
        let mut wrong = claim;
        match &mut wrong.action {
            OperationAction::Cancel {
                target_operation_id,
                ..
            }
            | OperationAction::Reconcile {
                target_operation_id,
                ..
            } => {
                *target_operation_id = "other-target".into();
            }
            _ => unreachable!(),
        }
        assert!(f
            .store
            .admit_settled_session_decision(credential, &wrong, &f.cid, "s-wait", Some(&held))
            .is_err());
        drop(held);
        decision.command = PeerCommand::Operation(wrong);
        assert!(f
            .store
            .admit_runtime_session_status(&decision, &f.identity, &settled, &wait())
            .is_err());
    }
    let bare = crate::OperationStateChange {
        owner_id: f.identity.clone(),
        operation_id: record.operation_id.clone(),
        record_id: record.record_id.clone(),
        conversation_id: None,
        session_id: None,
        state: "completed".into(),
        revision: 2,
        progress: false,
    };
    // Runtime entries need not repeat the original resource IDs.
    assert!(mark.matches(&bare));
    assert!(mark.matches(&crate::OperationStateChange {
        conversation_id: record.conversation_id.clone(),
        session_id: record.session_id.clone(),
        ..bare.clone()
    }));
    for field in 0..5 {
        let mut wrong = bare.clone();
        match field {
            0 => wrong.operation_id = "other".into(),
            1 => wrong.record_id = "different".into(),
            2 => wrong.owner_id = "someone-else".into(),
            3 => wrong.conversation_id = Some("foreign".into()),
            _ => wrong.session_id = Some("s-other".into()),
        }
        assert!(!mark.matches(&wrong));
    }
    request.command = PeerCommand::Binding;
    let mut sibling = request.clone();
    sibling.credentials = vec![f.admin.clone()];
    assert!(mark
        .acquire(&f.store, &sibling, &f.identity, &wait())
        .is_err());
    sibling = request.clone();
    sibling.device.id = "other".into();
    assert!(mark
        .acquire(&f.store, &sibling, &f.identity, &wait())
        .is_err());
    assert!(mark.acquire(&f.store, &request, "other", &wait()).is_err());
    {
        let _sql = f.store.connection().unwrap();
        let held = mark
            .acquire(&f.store, &request, &f.identity, &wait())
            .unwrap();
        assert!(held.covers(&[
            AuthorityScope::identity(&f.identity, AuthorityMode::Read).unwrap(),
            AuthorityScope::conversation(&f.cid, AuthorityMode::Read).unwrap(),
        ]));
    }
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "revoke-wake-key".into(),
                key_id: "key".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(!mark.current());
    assert!(mark
        .acquire(&f.store, &request, &f.identity, &wait())
        .is_err());
}
