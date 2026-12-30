use super::*;
use crate::{AuthorityWait, PeerCommand, RuntimeController};
use std::time::Duration;

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(1))
}

#[test]
fn the_next_signed_command_uses_the_installed_successor_and_current_session_without_legacy_rows() {
    let mut scope = listener();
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
        source: source.clone().into(),
        retained: scene.retained.clone().into(),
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
                assert!(pair.source.same(&original.source));
                assert!(pair.retained.same(&original.retained));
                drop(signed);
                let mut wrong = pair.clone();
                wrong.retained = pair.source.device().unwrap().clone().into();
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
    pair.source = scene.source.clone().into();
    incorrect(&pair);
    pair.source = source.into();
    pair.retained = pair.source.device().unwrap().clone().into();
    incorrect(&pair);
    pair.retained = scene.retained.clone().into();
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
    assert_eq!(
        pair.source.device().unwrap().runtime_successor_current(),
        Some(false)
    );
    incorrect(&pair);
}

/// The person who stays is on a phone that this server called. The phone is a
/// controlled record here: whether its line lives is the service's to say.
#[test]
fn a_called_phone_is_kept_only_as_the_present_person_of_this_very_session() {
    use crate::{
        InitialTelephoneMediaOrigin, InitialTelephoneParent, InitialTelephoneSignaling,
        InitialTelephoneSource, RetainedOrigin,
    };
    use connect_protocol::{
        membership::MemberView, provisioning::IdentityKind, session_control::Action,
        session_control::Request,
    };
    let mut scope = listener();
    scope.operations.push("connection.replace".into());
    let scene = Scene::with_scope(scope);
    let store = &scene.f.store;
    let kept = &scene.retained;
    let member = |identity: &str, participant: &str, epoch: u64| MemberView {
        participant_id: participant.into(),
        conversation_id: kept.conversation_id().into(),
        identity_id: identity.into(),
        kind: IdentityKind::Human,
        role: "member".into(),
        membership_epoch: epoch,
        active: true,
        removal_reason: None,
    };
    let called = InitialTelephoneSource {
        parent: InitialTelephoneParent::Invitation {
            record_id: "controlled-invitation".into(),
            request: Request {
                operation_id: "controlled-invitation".into(),
                conversation_id: kept.conversation_id().into(),
                session_id: kept.session_id().into(),
                by_participant: Some(scene.source.participant_id().into()),
                expected_revision: None,
                action: Action::Invite {
                    participants: vec![kept.participant_id().into()],
                    medium: "voice".into(),
                    intent: "call".into(),
                    capabilities: json!({"audio":["g.711-mu"]}),
                },
            },
        },
        conversation_id: kept.conversation_id().into(),
        session_id: kept.session_id().into(),
        caller: member(
            &scene.original.initiator,
            scene.source.participant_id(),
            scene.source.membership_epoch(),
        ),
        target: member(
            &scene.original.retained_owner,
            kept.participant_id(),
            kept.membership_epoch(),
        ),
        audience: Vec::new(),
        endpoint_id: "controlled-phone".into(),
        endpoint_revision: 1,
        device_id: "controlled-device".into(),
        device_kind: "telephone".into(),
        device_platform: "sip".into(),
        address: "sip:phone".into(),
        destination: "+15555550111".into(),
        route_owner_id: scene.original.initiator.clone(),
    };
    let phone = |of: &crate::Store, source: InitialTelephoneSource| {
        RetainedOrigin::Phone(InitialTelephoneMediaOrigin::controlled(
            InitialTelephoneSignaling::controlled(
                of,
                kept.connection_id(),
                kept.runtime_connection_id(),
                source,
            ),
        ))
    };
    let target = endpoint(&scene.f, vec!["audio".into()], "beside-a-phone");
    let mut pair = RuntimeController {
        candidate: None,
        source: scene.source.clone().into(),
        retained: phone(store, called.clone()),
        target: store
            .endpoint_directory()
            .unwrap()
            .verified(&target)
            .unwrap(),
        tenant: scene.original.tenant.clone(),
        durable_keys: scene.original.durable_keys,
        initiator: scene.original.initiator.clone(),
        retained_owner: scene.original.retained_owner.clone(),
    };
    let command = TransitionCommand {
        operation_id: "move-beside-a-phone".into(),
        conversation_id: kept.conversation_id().into(),
        session_id: kept.session_id().into(),
        connection_id: Some(scene.source.connection_id().into()),
        expected_revision: 4,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(target),
            candidate_connid: None,
            retained_connid: kept.connection_id().into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let actor = store.revalidate(&scene.request.credentials[0]).unwrap();
    let mut answer = |retained: RetainedOrigin| {
        pair.retained = retained;
        store
            .runtime_controller_membership(&actor, &command, &pair)
            .map(|membership| assert!(membership.current()))
            .map_err(|refused| refused.code.to_string())
    };
    let forbidden = Err("forbidden".to_string());
    let mut with = |change: &dyn Fn(&mut InitialTelephoneSource)| {
        let mut source = called.clone();
        change(&mut source);
        answer(phone(store, source))
    };
    assert_eq!(with(&|_| ()), Ok(()));
    for (why, change) in [
        (
            "a phone called for a private consultation",
            &(|s: &mut InitialTelephoneSource| {
                s.parent = InitialTelephoneParent::Consultation {
                    record_id: "controlled-consultation".into(),
                    connection_id: "controlled-parent".into(),
                }
            }) as &dyn Fn(&mut InitialTelephoneSource),
        ),
        ("its person left and came back", &|s| {
            s.target.membership_epoch += 1
        }),
        ("a phone of another Session", &|s| {
            s.session_id = "another-session".into()
        }),
        ("a phone of another Conversation", &|s| {
            s.conversation_id = "another-conversation".into()
        }),
        ("the mover's own participant", &|s| {
            s.target.participant_id = scene.source.participant_id().into()
        }),
    ] {
        assert_eq!(with(change), forbidden, "{why}");
    }
    // The same record of another server process names no line of this one.
    let elsewhere = Scene::new();
    assert_eq!(answer(phone(&elsewhere.f.store, called)), forbidden);
}
