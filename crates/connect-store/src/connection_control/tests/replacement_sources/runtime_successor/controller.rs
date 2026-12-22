use super::*;
use crate::{AuthorityWait, PeerCommand, RuntimeController};
use std::time::Duration;

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(1))
}

#[test]
fn the_next_signed_command_uses_the_installed_successor_and_current_session_without_legacy_rows() {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let scene = Scene::with_scope(scope);
    let f = &scene.f;
    let store = &f.store;
    let third = endpoint(f, vec!["audio".into()], "third");
    let proof = scene.admit();
    let source = store
        .runtime_successor_origin(
            &scene.source,
            &store.runtime_target_witness(&proof).unwrap(),
            &proof.runtime_session_witness().unwrap(),
            &scene.connection,
            CORE,
        )
        .unwrap();
    drop(proof);
    let mut pair = RuntimeController {
        candidate: None,
        source: source.clone(),
        retained: scene.retained.clone(),
        target: store
            .endpoint_directory()
            .unwrap()
            .verified(&third)
            .unwrap(),
        tenant: scene.original.tenant.clone(),
        durable_keys: scene.original.durable_keys,
        initiator: scene.original.initiator.clone(),
        retained_owner: scene.original.retained_owner.clone(),
    };
    let command = TransitionCommand {
        operation_id: "another-move".into(),
        conversation_id: f.cid.clone(),
        session_id: source.session_id().into(),
        connection_id: Some(source.connection_id().into()),
        expected_revision: 4,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(third),
            candidate_connid: None,
            retained_connid: pair.retained.connection_id().into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let mut request = scene.request.clone();
    request.command = PeerCommand::Transition(command.clone());
    let credential = &request.credentials[0];
    let actor = store.revalidate(credential).unwrap();
    let before = || {
        [
            "operations",
            "connections",
            "native_replacements",
            "journal",
        ]
        .map(|t| f.count(t))
    };
    let counts = before();
    let legacy = store.admit_peer_authority(&request, &wait());
    assert!(
        legacy.is_err(),
        "control: runtime-only source has no legacy row"
    );
    let held = store.connection().unwrap();
    assert!(!held
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM connections WHERE id=?1)",
            [source.connection_id()],
            |r| r.get::<_, bool>(0)
        )
        .unwrap());
    let admit =
        |pair: &RuntimeController| store.admit_runtime_controller_peer(&request, &wait(), pair);
    #[cfg(feature = "test-support")]
    {
        // The command connection is held above. Occupy every snapshot
        // reader too, including for an incorrect retained generation.
        assert!(store.has_session_journal());
        store
            .with_conversation_readers_held_for_test(|| {
                let signed = admit(&pair).unwrap();
                assert!(signed.current());
                let original = signed.replacement_pair().unwrap();
                assert!(Arc::ptr_eq(&pair.source, &original.source));
                assert!(Arc::ptr_eq(&pair.retained, &original.retained));
                drop(signed);
                let mut wrong = pair.clone();
                wrong.retained = pair.source.clone();
                assert!(admit(&wrong).is_err_and(|e| e.code == "forbidden"));
            })
            .unwrap();
    }
    let signed = admit(&pair).unwrap();
    let pin = signed.runtime_controller_witness().unwrap();
    let session = store
        .runtime_controller_membership(&actor, &command, &pair)
        .unwrap();
    assert!(session.current());
    assert_eq!(
        signed.controller_record(credential, &command).unwrap(),
        None
    );
    let mut changed = command.clone();
    changed.expected_revision += 1;
    assert!(signed.controller_record(credential, &changed).is_err());
    assert!(signed.controller_record("other", &command).is_err());
    assert!(signed.runtime_session_witness().is_none());
    assert!(store
        .require_peer_transition(&held, &signed, credential, &command)
        .is_err());
    drop(signed);
    let incorrect = |pair: &RuntimeController| assert!(admit(pair).is_err());
    pair.source = scene.source.clone();
    incorrect(&pair);
    pair.source = source;
    pair.retained = pair.source.clone();
    incorrect(&pair);
    pair.retained = scene.retained.clone();
    pair.retained_owner = actor.identity_id.clone();
    incorrect(&pair);
    pair.retained_owner = scene.original.retained_owner.clone();
    pair.durable_keys.1 += 1;
    incorrect(&pair);
    pair.durable_keys.1 -= 1;
    assert!(admit(&pair).is_ok());
    drop(held);
    assert_eq!(counts, before());
    scene.revoke(credential);
    assert!(!pin.current());
    assert_eq!(pair.source.runtime_successor_current(), Some(false));
    incorrect(&pair);
}
