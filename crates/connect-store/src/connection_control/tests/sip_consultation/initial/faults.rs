//! Change the installation that issued the original. Each authority change
//! crosses the same writer boundary as a production grant withdrawal.
use super::*;

pub(in crate::connection_control::tests::sip_consultation) fn revoke(f: &Fixture, key: &str) {
    f.revoke_key(key);
    assert!(f.store.revalidate(key).is_err());
}

pub(in crate::connection_control::tests::sip_consultation) fn clear_operations(
    f: &Fixture,
    key: &str,
) {
    f.set_operations(key, &[]);
}

pub(in crate::connection_control::tests::sip_consultation) fn endpoint(
    f: &Fixture,
    policy: &InitialTelephonePolicy,
) {
    let owner = f.store.revalidate(&policy.route_credential_id).unwrap();
    let key = f
        .store
        .issue(&owner.identity_id, Scope::operator(), crate::now() + 600)
        .unwrap();
    crate::provisioning::endpoint_fixture::withdraw(&f.store, &key.id, &policy.endpoint_id);
}

pub(in crate::connection_control::tests::sip_consultation) fn remove(f: &Fixture, index: usize) {
    assert_eq!(f.remove_member(index).participant_id, f.pids[index]);
}

pub(in crate::connection_control::tests::sip_consultation) fn leave(f: &Fixture, index: usize) {
    f.session_control(
        index,
        "leave-sip-interval",
        f.runtime_session().session.topology_revision,
        connect_protocol::session_control::Action::Leave {
            participant_id: f.pids[index].clone(),
        },
    )
    .unwrap();
}

pub(in crate::connection_control::tests::sip_consultation) fn cancel(
    f: &Fixture,
    root: &NativeConsultationOrigin,
) {
    cancel_operation(f, &root.request().operation_id);
}

pub(super) fn cancel_operation(f: &Fixture, id: &str) {
    f.store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "cancel-private-call".into(),
                target_operation_id: id.into(),
                reason: None,
            },
        )
        .unwrap();
}

pub(in crate::connection_control::tests::sip_consultation) fn claim(
    f: &Fixture,
    root: &NativeConsultationOrigin,
) {
    let connect_protocol::transitions::TransitionIntent::Consult {
        retained_connid, ..
    } = &root.request().intent
    else {
        panic!()
    };
    let held = f.controlled_conversation_writer(0);
    crate::transitions::private_execution::fixture::claim(
        &f.store,
        &f.keys[0],
        &serde_json::json!({"remote":{"connection_id":retained_connid}}),
        root.record_id(),
        &held,
        || Ok(()),
    )
    .unwrap();
    let row = roots::row(&f.store.connection().unwrap(), root.record_id(), false)
        .unwrap()
        .unwrap();
    assert_eq!(row.record.state, State::Preparing);
    assert!(row.worker.is_some());
}
