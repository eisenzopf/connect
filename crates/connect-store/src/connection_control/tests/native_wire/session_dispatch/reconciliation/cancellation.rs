//! The original read must coexist with a cancel of this exact child.
use super::*;
use connect_protocol::transitions::OperationAction;

pub(super) fn admit_under_held_selection(
    f: &Fixture,
    signed: &crate::PeerAuthorityRequest,
    plan: &crate::PreparedControl,
    record: &str,
) {
    let wire = plan.intent();
    let origin = plan.origin();
    let live = crate::RuntimeOffer {
        observed_generation: Some(origin.generation()),
        command: crate::RuntimeConnectionCommand::Reconcile(plan.audience().request_digest()),
        tenant: plan.tenant().into(),
        owner: plan.owner().into(),
        durable_keys: plan.keys(),
        operation: wire.operation_id.clone(),
        record: record.into(),
        conversation: wire.conversation_id.clone(),
        session: wire.session_id.clone(),
        source: wire.connection_id.clone(),
        participant: origin.participant_id().into(),
        epoch: origin.membership_epoch(),
        accepted_revision: 1,
        audience: Some(plan.audience().clone()),
    };
    let admit = |action| {
        let mut request = signed.clone();
        request.command = crate::PeerCommand::Operation(crate::PeerOperationClaim {
            action,
            conversation_id: Some(wire.conversation_id.clone()),
            session_id: Some(wire.session_id.clone()),
            connection_id: Some(wire.connection_id.clone()),
        });
        f.store.admit_runtime_offer_peer(
            &request,
            &crate::AuthorityWait::new(Duration::from_secs(1)),
            &live,
        )
    };
    let cancel = |id: &str| OperationAction::Cancel {
        operation_id: "stop-reoffer".into(),
        target_operation_id: id.into(),
        reason: None,
    };
    let read = admit(OperationAction::Get {
        operation_id: wire.operation_id.clone(),
    })
    .unwrap();
    assert_eq!(read.offer_record(), Some(record));
    drop(read);
    assert!(admit(cancel("different")).is_err());
    let guard =
        admit(cancel(&wire.operation_id)).expect("the original reoffer blocked its own cancel");
    assert!(guard.current());
    assert_eq!(guard.offer_record(), Some(record));
    assert!(f.store.prepare_session_control(&guard).is_err());
}
