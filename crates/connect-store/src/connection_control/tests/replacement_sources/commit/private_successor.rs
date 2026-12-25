//! Store custody and current authorization controls using controlled engine
//! observations. Actual decoded private replacement/return lives in server tests.
use super::*;
use crate::changed_rows::Changed as _;
use crate::connection_control::private_consultation::replacement_lineage;

mod return_binding;

fn private_scene() -> (Movement, String) {
    finish_private_scene(consultation_audiences::established_fixture())
}

fn finish_private_scene(scene: consultation_audiences::EstablishedFixture) -> (Movement, String) {
    let (f, sources, partner, consultation, _execution, receipt) = scene;
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    assert_eq!(
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap()
            .state,
        OperationState::Completed
    );
    let parent = consultation.record_id().to_owned();
    let target = super::super::endpoint(&f, vec!["audio".into()], "replacement");
    let key = super::super::key(&f);
    let revision = f.topology_revision("session");
    let command = TransitionCommand {
        operation_id: "replace-private-primary".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(sources[0].connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(target),
            candidate_connid: None,
            retained_connid: partner.connection_id().into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_replacement_origin(&key, command.clone())
        .unwrap();
    let scene = vec![
        sources[0].clone(),
        partner,
        sources[1].clone(),
        sources[2].clone(),
    ];
    let prepared = super::super::allocation::prepared_target_for_scene(
        &["stream.subscribe"],
        (f, key, command, origin, scene),
    );
    (fixture_prepared(true, prepared), parent)
}
fn private_capture(m: &Movement, parent: &str) -> crate::NativeReplacementCommitted {
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let expected = attempt.expected().unwrap();
    let mut observed = ready(&read, &expected);
    observed.private_consultation = Some(parent.into());
    attempt.committed(expected, &observed).unwrap()
}
fn complete(m: &Movement, parent: &str) -> Arc<NativeMediaOrigin> {
    let captured = private_capture(m, parent);
    m.f.store
        .record_native_replacement_committed(&captured)
        .unwrap();
    m.f.store
        .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
        .unwrap()
}
fn assert_private(m: &Movement, target: &NativeMediaOrigin) {
    assert!(m
        .f
        .store
        .try_native_media_read(target, Some(&m.sources[1]))
        .unwrap()
        .current());
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[1], Some(target))
        .unwrap()
        .current());
    for outside in &m.sources[2..] {
        assert!(m
            .f
            .store
            .try_native_media_read(target, Some(outside))
            .is_err());
        assert!(m
            .f
            .store
            .try_native_media_read(outside, Some(target))
            .is_err());
    }
}

#[test]
fn private_successor_restart_cannot_reopen_the_previous_runtime_or_public_fallback() {
    let (m, parent) = private_scene();
    let target = complete(&m, &parent);
    let path = m.f.store.path().to_owned();
    drop(m.f.store);
    let successor = Store::open_owned_for_test(&path, connect_protocol::Limits::default()).unwrap();
    assert!(successor.try_native_media_read(&target, None).is_err());
    assert!(successor
        .try_native_media_read(&m.sources[1], Some(&target))
        .is_err());
    let c = successor.connection().unwrap();
    assert!(
        crate::connection_control::private_consultation::active::current(&successor, &c, &parent)
            .is_err()
    );
    assert!(
        replacement_lineage::floor(&c, target.connection_id())
            .unwrap()
            .is_some(),
        "historical context remains restrictive without granting current IO"
    );
}

#[test]
fn private_successor_new_target_still_requires_original_private_recipient_and_subscription_scope() {
    for permission in ["subscription", "recipient"] {
        let (m, parent) = private_scene();
        let target = complete(&m, &parent);
        assert_private(&m, &target);
        let mut scope =
            m.f.store
                .revalidate(&m.target_request.credentials[0])
                .unwrap()
                .scope;
        match permission {
            "subscription" => scope
                .operations
                .retain(|operation| operation != "stream.subscribe"),
            "recipient" => scope.recipients.clear(),
            _ => unreachable!(),
        }
        m.f.change_fixture()
            .execute(
                "UPDATE credentials SET operations=?2,recipients=?3 WHERE id=?1",
                params![
                    m.target_request.credentials[0],
                    serde_json::to_string(&scope.operations).unwrap(),
                    serde_json::to_string(&scope.recipients).unwrap()
                ],
            )
            .changed();
        assert!(
            m.f.store
                .try_native_media_read(&m.sources[1], Some(&target))
                .is_err(),
            "{permission}"
        );
        assert!(
            m.f.store
                .try_native_media_read(&target, Some(&m.sources[1]))
                .is_err(),
            "{permission}"
        );
        assert!(m
            .f
            .store
            .try_native_media_read(&m.sources[2], Some(&target))
            .is_err());
    }
}
