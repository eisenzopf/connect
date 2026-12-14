use super::*;
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};

#[test]
fn signed_and_http_command_replay_require_the_original_epoch_and_live_replace_permission() {
    let (f, mut original) = setup();
    let command = TransitionCommand {
        operation_id: original.operation.clone(),
        conversation_id: original.conversation.clone(),
        session_id: original.session.clone(),
        connection_id: Some(original.source.clone()),
        expected_revision: 4,
        intent: TransitionIntent::Replace {
            retained_connid: original.retained.clone(),
            endpoint_id: Some("endpoint".into()),
            candidate_connid: None,
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let request = |command: &TransitionCommand| PeerAuthorityRequest {
        command: PeerCommand::Transition(command.clone()),
        ..f.request.clone()
    };
    let signed = |original: &RuntimeReplacement, command: &TransitionCommand| {
        f.store
            .admit_runtime_replay_peer(&request(command), &wait(), original)
    };
    let http = |original: &RuntimeReplacement, command: &TransitionCommand| {
        f.store
            .admit_runtime_replay(&f.user, crate::now() + 60, command, original, &wait())
    };
    let held = f.store.connection().unwrap();
    let proof = signed(&original, &command).unwrap();
    let witness = proof.runtime_controller_witness().unwrap();
    assert_eq!(
        proof.controller_record(&f.user, &command).unwrap(),
        Some("original")
    );
    assert!(f
        .store
        .require_peer_transition(&held, &proof, &f.user, &command)
        .is_err());
    let guard = http(&original, &command).unwrap();
    assert_eq!(guard.replacement_record(), "original");
    assert!(guard.current() && witness.current());
    drop((guard, proof));
    let denied = |original: &RuntimeReplacement, command: &TransitionCommand| {
        assert!(signed(original, command).is_err());
        assert!(http(original, command).is_err());
    };
    for n in 0..4 {
        let mut changed = command.clone();
        match n {
            0 => changed.operation_id = "other".into(),
            1 => changed.session_id = "other".into(),
            2 => changed.connection_id = Some("other".into()),
            _ => changed.conversation_id = "other".into(),
        }
        denied(&original, &changed);
    }
    original.epoch += 1;
    denied(&original, &command);
    original.epoch -= 1;
    original.durable_keys.0 += 1;
    denied(&original, &command);
    original.durable_keys.0 -= 1;
    drop(held);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store
        .set_credential_operations_for_test(
            &admin,
            &f.identity,
            &f.user,
            &["connection.replace".into()],
        )
        .unwrap();
    assert!(signed(&original, &command).is_ok() && http(&original, &command).is_ok());
    assert!(f
        .store
        .admit_runtime_operation(
            &f.user,
            crate::now() + 60,
            &claim(&original, false),
            &original,
            &wait()
        )
        .is_err());
    f.store
        .set_credential_operations_for_test(&admin, &f.identity, &f.user, &["operation.get".into()])
        .unwrap();
    assert!(!witness.current());
    denied(&original, &command);
    assert_no_legacy(&f);
}
