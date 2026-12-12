//! Store custody and current authorization controls using controlled engine
//! observations. Actual decoded private replacement/return lives in server tests.
use super::*;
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
    let revision = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT topology_revision FROM sessions WHERE id='session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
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
fn original_selection(m: &Movement, parent: &str) -> String {
    m.f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT selection_json FROM native_private_lifetimes WHERE operation_record_id=?1",
            [parent],
            |r| r.get(0),
        )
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
fn installed_private_successor_survives_recording_and_refuses_public_and_retired_sources() {
    let (private, parent_seal) =
        consultation_audiences::capture_started_fixture(true, |f, _, _, attempt, read| {
            f.store
                .seal_native_private_consultation(attempt, read)
                .unwrap()
        });
    let (m, parent) = finish_private_scene(private);
    let _watcher = m.f.store.start_media_authorization_watcher().unwrap();
    let (captured, epochs) = {
        let read =
            m.f.store
                .try_native_replacement_scene_write(&m.origin, &m.sources)
                .unwrap();
        let attempt =
            m.f.store
                .begin_native_replacement_commit(m.origin.clone(), &read)
                .unwrap();
        let target = attempt.activation().origin().clone();
        let partner = m.sources[1].clone();
        let format =
            std::collections::BTreeSet::from([
                crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
            ]);
        let route = |target: Arc<NativeMediaOrigin>, source: Option<Arc<NativeMediaOrigin>>| {
            crate::NativeEstablishedRouteRequest {
                target,
                footprint: crate::EstablishedRtpFootprint {
                    target: format.clone(),
                    source: source.as_ref().map(|_| format.clone()),
                },
                source,
            }
        };
        let selected = || {
            vec![
                route(target.clone(), None),
                route(partner.clone(), None),
                route(target.clone(), Some(partner.clone())),
                route(partner.clone(), Some(target.clone())),
            ]
        };
        for forbidden in [&m.sources[0], &m.sources[2]] {
            let mut invalid = selected();
            invalid[3] = route(target.clone(), Some(forbidden.clone()));
            assert!(
                m.f.store
                    .stage_native_private_replacement_rtp(
                        &attempt,
                        &read,
                        parent_seal.clone(),
                        invalid,
                    )
                    .is_err()
            );
        }
        let epochs =
            m.f.store
                .stage_native_private_replacement_rtp(&attempt, &read, parent_seal, selected())
                .unwrap()
                .into_iter()
                .map(|permit| permit.into_binding(()))
                .collect::<Vec<_>>();
        let expected = attempt.expected().unwrap();
        let mut observed = ready(&read, &expected);
        observed.private_consultation = Some(parent);
        (attempt.committed(expected, &observed).unwrap(), epochs)
    };
    // The Store cannot grant public packet visibility. Its installed private
    // route can stay current while history waits for the actual Core result.
    {
        let writer = m.f.controlled_conversation_writer(0);
        let c = m.f.store.connection_with_authority(&writer).unwrap();
        assert!(m
            .f
            .store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &m.f.cid,
                crate::AuthorityMode::Read
            )
            .unwrap(),])
            .is_err());
        assert!(epochs.iter().all(|route| route.packet_epoch().current()));
        assert!(c.is_autocommit());
    }
    m.f.store
        .record_native_replacement_committed(&captured)
        .unwrap();
    m.f.store
        .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
        .unwrap();
    assert!(epochs.iter().all(|route| route.packet_epoch().current()));
    let writer = m.f.controlled_conversation_writer(2);
    let c = m.f.store.connection_with_authority(&writer).unwrap();
    c.execute(
        "UPDATE credentials SET revoked=1 WHERE id=?1",
        [&m.f.keys[2]],
    )
    .unwrap();
    assert!(epochs.iter().all(|route| !route.packet_epoch().current()));
    assert!(epochs.iter().all(|route| !route.is_terminal()));
    drop(c);
    assert!(epochs.iter().all(|route| route.is_terminal()));
}

#[test]
fn private_successor_requires_actual_matching_parent_and_preserves_immutable_history_and_return() {
    let (m, parent) = private_scene();
    let original = original_selection(&m, &parent);
    let target = complete(&m, &parent);
    assert_private(&m, &target);
    assert_eq!(original_selection(&m, &parent), original);
    let c = m.f.store.connection().unwrap();
    assert_eq!(
        replacement_lineage::primary_for_return(&c, &parent, m.f.store.runtime_epoch()).unwrap(),
        target.connection_id()
    );
    assert_eq!(
        replacement_lineage::floor(&c, m.sources[1].connection_id())
            .unwrap()
            .unwrap()
            .partner,
        target.connection_id()
    );
    assert_eq!(
        replacement_lineage::floor(&c, target.connection_id())
            .unwrap()
            .unwrap()
            .record,
        parent
    );
    drop(c);
    let identity = m.f.store.revalidate(&m.key).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.consult.return".into(), "stream.subscribe".into()]);
    let return_key =
        m.f.store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    let revision =
        m.f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT topology_revision FROM sessions WHERE id='session'",
                [],
                |r| r.get(0),
            )
            .unwrap();
    let command = TransitionCommand {
        operation_id: "return-successor-private".into(),
        conversation_id: m.f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(target.connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: parent.clone(),
            retained_connid: m.sources[2].connection_id().into(),
        },
        payload_extensions: Default::default(),
    };
    m.f.store
        .admit_transition_command(&return_key, command.clone())
        .unwrap();
    let origin =
        m.f.store
            .native_consultation_return_origin(&return_key, command)
            .unwrap();
    let mut actual = m.sources[1..].to_vec();
    actual.push(target);
    assert!(m
        .f
        .store
        .try_native_return_read(&origin, &actual, &[])
        .is_ok());
    assert_eq!(original_selection(&m, &parent), original);
}

#[test]
fn private_successor_wrong_or_missing_parent_cannot_be_captured_as_public() {
    for supplied in [None, Some("other-private-root")] {
        let (m, _parent) = private_scene();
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
        observed.private_consultation = supplied.map(str::to_owned);
        assert!(attempt.committed(expected, &observed).is_err());
    }
}

#[test]
fn private_successor_requires_current_target_key_device_membership_generation_and_runtime() {
    for mutation in [
        "key",
        "credential",
        "device",
        "generation",
        "membership",
        "runtime",
        "expiry",
    ] {
        let (m, parent) = private_scene();
        let target = complete(&m, &parent);
        assert_private(&m, &target);
        let c = m.f.change_fixture();
        match mutation {
            "key" => {
                c.execute(
                    "UPDATE peer_signing_keys SET revoked=1 WHERE key_id=?1",
                    [&m.target_request.key_id],
                )
                .unwrap();
            }
            "credential" => {
                c.execute(
                    "UPDATE credentials SET revoked=1 WHERE id=?1",
                    [&m.target_request.credentials[0]],
                )
                .unwrap();
            }
            "device" => {
                c.execute(
                    "UPDATE devices SET revoked=1 WHERE id=?1",
                    [&m.target_request.device.id],
                )
                .unwrap();
            }
            "generation" => {
                c.execute(
                    "UPDATE connections SET generation=generation+1 WHERE id=?1",
                    [target.connection_id()],
                )
                .unwrap();
            }
            "membership" => {
                c.execute(
                    "UPDATE participants SET active=0 WHERE participant_id=?1",
                    [target.participant_id()],
                )
                .unwrap();
            }
            "runtime" => {
                c.execute(
                    "UPDATE connections SET observed_runtime_id='wrong-runtime' WHERE id=?1",
                    [target.connection_id()],
                )
                .unwrap();
            }
            "expiry" => {
                c.execute(
                    "UPDATE credentials SET expires_at=?2 WHERE id=?1",
                    params![m.target_request.credentials[0], crate::now() - 1],
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        drop(c);
        assert!(
            m.f.store
                .try_native_media_read(target.as_ref(), Some(&m.sources[1]))
                .is_err(),
            "{mutation}"
        );
        assert!(
            m.f.store
                .try_native_media_read(&m.sources[1], Some(target.as_ref()))
                .is_err(),
            "{mutation}"
        );
        assert!(
            m.f.store
                .try_native_media_read(&m.sources[2], Some(target.as_ref()))
                .is_err(),
            "{mutation}: no public fallback"
        );
    }
}

#[test]
fn private_successor_old_key_cannot_authorize_new_physical_owner_or_revoke_its_independent_grant() {
    let (m, parent) = private_scene();
    let target = complete(&m, &parent);
    assert_private(&m, &target);
    let admin = m.f.store.revalidate(&m.f.admin).unwrap();
    m.f.store.revoke(&admin, &m.f.keys[0]).unwrap();
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[0], Some(&m.sources[1]))
        .is_err());
    assert_private(&m, &target);
    m.f.store
        .revoke(&admin, &m.target_request.credentials[0])
        .unwrap();
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[1], Some(&target))
        .is_err());
}

#[test]
fn private_successor_original_private_expiry_is_not_renewed_by_longer_target_grant() {
    let (m, parent) = private_scene();
    // A short original current grant followed by a longer target grant must not
    // extend the private context. The deadline becomes immutable at capture.
    let original_until = crate::now() + 2;
    m.f.change_fixture()
        .execute(
            "UPDATE credentials SET expires_at=?2 WHERE id=?1",
            params![m.f.keys[0], original_until],
        )
        .unwrap();
    let captured = private_capture(&m, &parent);
    m.f.store
        .record_native_replacement_committed(&captured)
        .unwrap();
    let target =
        m.f.store
            .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
            .unwrap();
    let c = m.f.change_fixture();
    let original = original_selection_unlocked(&c, &parent);
    let resolved = replacement_lineage::resolve(
        &c,
        &parent,
        &original,
        m.sources[0].connection_id(),
        m.f.store.runtime_epoch(),
    )
    .unwrap();
    let original: Value = serde_json::from_str(&original).unwrap();
    let upper = original["private"]
        .as_array()
        .unwrap()
        .iter()
        .chain(std::iter::once(&original["remote"]))
        .filter_map(|v| v["physical_expires_at"].as_i64())
        .min()
        .unwrap();
    assert!(resolved.private_expires_at.unwrap() <= upper);
    drop(c);
    let read =
        m.f.store
            .try_native_media_read(&m.sources[1], Some(&target))
            .unwrap();
    assert!(read.expires_at() <= resolved.private_expires_at.unwrap());
    assert!(resolved.private_expires_at.unwrap() <= original_until);
    drop(read);
    let wait = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while crate::now() < original_until && std::time::Instant::now() < wait {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(crate::now() >= original_until);
    assert!(
        m.f.store
            .revalidate(&m.target_request.credentials[0])
            .is_ok(),
        "fresh target grant is still live"
    );
    assert!(
        m.f.store
            .try_native_media_read(&m.sources[1], Some(&target))
            .is_err(),
        "private lifetime cannot renew through it"
    );
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[2], Some(&target))
        .is_err());
}
fn original_selection_unlocked(c: &rusqlite::Connection, parent: &str) -> String {
    c.query_row(
        "SELECT selection_json FROM native_private_lifetimes WHERE operation_record_id=?1",
        [parent],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn private_successor_stopped_capture_never_publishes_a_private_or_public_owner() {
    let (m, parent) = private_scene();
    let captured = private_capture(&m, &parent);
    m.f.store
        .record_native_replacement_committed(&captured)
        .unwrap();
    let origin = captured.activation().origin();
    let absent =
        super::super::candidate::Absent(origin.runtime_connection_id().into(), origin.generation());
    let stopped =
        m.f.store
            .project_native_replacement_stopped(&captured, &absent)
            .unwrap();
    assert!(m.f.store.try_native_media_read(&stopped, None).is_err());
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[1], Some(&stopped))
        .is_err());
    let c = m.f.store.connection().unwrap();
    assert_ne!(
        replacement_lineage::primary_for_return(&c, &parent, m.f.store.runtime_epoch()).unwrap(),
        stopped.connection_id()
    );
}

#[test]
fn private_successor_same_capture_replay_has_one_effect_and_conflicting_history_is_refused() {
    let (m, parent) = private_scene();
    let captured = private_capture(&m, &parent);
    m.f.store
        .record_native_replacement_committed(&captured)
        .unwrap();
    let target =
        m.f.store
            .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
            .unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let replay =
        m.f.store
            .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
            .unwrap();
    assert_eq!(target.connection_id(), replay.connection_id());
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    let c = m.f.store.connection().unwrap();
    let selected = original_selection_unlocked(&c, &parent);
    let mut changed: Value = serde_json::from_str(&selected).unwrap();
    changed["private"][0]["generation"] = json!(999);
    assert!(replacement_lineage::resolve(
        &c,
        &parent,
        &changed.to_string(),
        m.sources[0].connection_id(),
        m.f.store.runtime_epoch()
    )
    .is_err());
    assert!(c.execute("UPDATE native_replacement_steps SET observation_json='{}' WHERE operation_record_id=?1 AND phase='commit'",[target.offer_record_id()]).is_err(),"captured lineage is immutable");
}

#[test]
fn private_successor_cancelled_before_commit_retains_original_private_pair() {
    let (m, _parent) = private_scene();
    cancel(&m.f, &m.key, &m.command);
    assert!(m
        .f
        .store
        .try_native_replacement_scene_read(&m.origin, &m.sources)
        .is_err());
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[0], Some(&m.sources[1]))
        .unwrap()
        .current());
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[1], Some(&m.sources[0]))
        .unwrap()
        .current());
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[2], Some(&m.sources[0]))
        .is_err());
}

fn second_scene(m: Movement, first: Arc<NativeMediaOrigin>) -> Movement {
    let Movement {
        f, key, sources, ..
    } = m;
    let endpoint = super::super::endpoint(&f, vec!["audio".into()], "replacement-2");
    let revision = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT topology_revision FROM sessions WHERE id='session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let command = TransitionCommand {
        operation_id: "replace-private-primary-again".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(first.connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: sources[1].connection_id().into(),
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
    let mut scene = vec![first];
    scene.extend(sources[1..].iter().cloned());
    let prepared = super::super::allocation::prepared_target_for_scene_named(
        &["stream.subscribe"],
        (f, key, command, origin, scene),
        "second-private",
    );
    fixture_prepared(true, prepared)
}

#[test]
fn private_successor_second_generation_pins_exact_confirmed_predecessor_and_old_floor_stays_restrictive(
) {
    let (m, parent) = private_scene();
    let original = original_selection(&m, &parent);
    let first = complete(&m, &parent);
    let first_record = first.offer_record_id().to_owned();
    let m = second_scene(m, first.clone());
    let second = complete(&m, &parent);
    assert_eq!(second.generation(), first.generation() + 1);
    assert_private(&m, &second);
    assert!(m
        .f
        .store
        .try_native_media_read(&first, Some(&m.sources[1]))
        .is_err());
    let c = m.f.store.connection().unwrap();
    let observation:String=c.query_row("SELECT observation_json FROM native_replacement_steps WHERE operation_record_id=?1 AND phase='commit'",[second.offer_record_id()],|r|r.get(0)).unwrap();
    let value: Value = serde_json::from_str(&observation).unwrap();
    assert_eq!(
        value["projection"]["private_successor"]["predecessor_record_id"],
        first_record
    );
    assert!(
        value["projection"]["private_successor"]["predecessor_capture_sha256"]
            .as_str()
            .is_some()
    );
    assert_eq!(
        replacement_lineage::floor(&c, first.connection_id())
            .unwrap()
            .unwrap()
            .partner,
        m.sources[1].connection_id()
    );
    assert_eq!(
        replacement_lineage::primary_for_return(&c, &parent, m.f.store.runtime_epoch()).unwrap(),
        second.connection_id()
    );
    drop(c);
    assert_eq!(original_selection(&m, &parent), original);
}

#[test]
fn private_successor_changed_or_missing_predecessor_root_and_physical_tuple_are_refused() {
    for change in [
        "root",
        "digest",
        "connection",
        "epoch",
        "core",
        "missing-parent",
        "foreign-parent",
    ] {
        let (m, parent) = private_scene();
        let first = complete(&m, &parent);
        let m = second_scene(m, first);
        let second = complete(&m, &parent);
        assert_private(&m, &second);
        // The production trigger rejects edits. For this isolated corruption
        // control only, remove that protection to exercise the reader's exact
        // ancestry checks against still-retained real committed predecessor rows.
        let c = m.f.change_fixture();
        let raw:String=c.query_row("SELECT observation_json FROM native_replacement_steps WHERE operation_record_id=?1 AND phase='commit'",[second.offer_record_id()],|r|r.get(0)).unwrap();
        let mut value: Value = serde_json::from_str(&raw).unwrap();
        let lineage = &mut value["projection"]["private_successor"];
        match change {
            "missing-parent" => *lineage = Value::Null,
            "foreign-parent" => lineage["consultation_record_id"] = json!("missing-consultation"),
            "root" => lineage["predecessor_record_id"] = json!("missing-predecessor"),
            "digest" => lineage["predecessor_capture_sha256"] = json!("wrong-capture"),
            "connection" => {
                lineage["predecessor"]["connection_id"] = json!(m.sources[2].connection_id())
            }
            "epoch" => lineage["predecessor"]["membership_epoch"] = json!(999),
            "core" => {
                lineage["predecessor"]["runtime_connection_id"] = json!("wrong-physical-port")
            }
            _ => unreachable!(),
        }
        assert!(c.execute("UPDATE native_replacement_steps SET observation_json=?2 WHERE operation_record_id=?1 AND phase='commit'",params![second.offer_record_id(),value.to_string()]).is_err());
        c.execute_batch("DROP TRIGGER native_replacement_step_immutable")
            .unwrap();
        c.execute("UPDATE native_replacement_steps SET observation_json=?2 WHERE operation_record_id=?1 AND phase='commit'",params![second.offer_record_id(),value.to_string()]).unwrap();
        drop(c);
        assert!(
            m.f.store
                .try_native_media_read(&m.sources[1], Some(&second))
                .is_err(),
            "{change}"
        );
        assert!(
            m.f.store
                .try_native_media_read(&m.sources[2], Some(&second))
                .is_err(),
            "{change}: never public"
        );
    }
}

#[test]
fn private_successor_restart_cannot_reopen_the_previous_runtime_or_public_fallback() {
    let (m, parent) = private_scene();
    let target = complete(&m, &parent);
    let path = m.f.store.path().to_owned();
    drop(m.f.store);
    let successor = Store::open(&path, connect_protocol::Limits::default()).unwrap();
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
            .unwrap();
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

#[test]
fn private_successor_packet_interval_drains_before_original_target_authority_writer() {
    let (m, parent) = private_scene();
    let target = complete(&m, &parent);
    let interval =
        m.f.store
            .try_native_media_read(&m.sources[1], Some(&target))
            .unwrap();
    let identity =
        m.f.store
            .revalidate(&m.target_request.credentials[0])
            .unwrap()
            .identity_id;
    let scopes = [crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap()];
    assert!(m.f.store.try_acquire_authority(&scopes).is_err());
    assert!(interval.current());
    drop(interval);
    drop(m.f.store.try_acquire_authority(&scopes).unwrap());
    assert_private(&m, &target);
}

fn lineage_cache_counts(m: &Movement) -> (u64, u64, u64, u64) {
    (
        m.f.count("operations"),
        m.f.count("operation_effects"),
        m.f.count("native_replacement_steps"),
        m.f.count("journal"),
    )
}

// Exact byte-for-byte hot-path SQL. Preparing this statement is not execution:
// VmStep can rise only when floor() actually executes this compiled statement.
const LINEAGE_ANCESTRY_STATEMENT: &str = "WITH /*completed replacements only*/ RECURSIVE ancestry(id) AS (SELECT ?1 UNION SELECT o.connection_id FROM ancestry a JOIN native_replacements n ON n.candidate_connection_id=a.id JOIN operations o ON o.record_id=n.operation_record_id WHERE o.connection_id IS NOT NULL) SELECT EXISTS(SELECT 1 FROM ancestry a JOIN native_private_content_floors f ON f.connection_id=a.id)";

#[test]
fn private_successor_floor_executes_the_original_cached_ancestry_statement() {
    use rusqlite::StatementStatus;
    let m = fixture(true);
    let before = lineage_cache_counts(&m);
    let c = m.f.store.connection().unwrap();
    let seed = c.prepare_cached(LINEAGE_ANCESTRY_STATEMENT).unwrap();
    seed.reset_status(StatementStatus::VmStep);
    assert_eq!(seed.get_status(StatementStatus::VmStep), 0);
    drop(seed);
    // A remembered answer runs no SQL; forgetting it makes floor() read again.
    let forget = || {
        m.f.store
            .runtime_ownership
            .permit(m.f.store.path())
            .unwrap()
            .unwrap()
            .facts()
            .forget_for_test()
    };
    forget();
    assert!(replacement_lineage::floor(&c, m.sources[0].connection_id())
        .unwrap()
        .is_none());
    let reused = c.prepare_cached(LINEAGE_ANCESTRY_STATEMENT).unwrap();
    assert!(reused.get_status(StatementStatus::VmStep) > 0,
        "floor() compiled a separate ancestry statement instead of executing the original cached statement");
    assert!(reused.reset_status(StatementStatus::VmStep) > 0);
    assert_eq!(reused.get_status(StatementStatus::VmStep), 0);
    drop(reused);
    forget();
    // A second actual connection ID executes the same compiled query with fresh
    // bindings. Neither the compiled program nor its cache is a result cache.
    assert!(replacement_lineage::floor(&c, m.sources[1].connection_id())
        .unwrap()
        .is_none());
    let reused = c.prepare_cached(LINEAGE_ANCESTRY_STATEMENT).unwrap();
    assert!(reused.get_status(StatementStatus::VmStep) > 0);
    drop(reused);
    drop(c);
    assert_eq!(lineage_cache_counts(&m), before);
}

#[test]
fn private_successor_cached_ancestry_observes_changed_floors_and_current_revocation() {
    let (m, parent) = private_scene();
    let read =
        m.f.store
            .try_native_replacement_scene_read(&m.origin, &m.sources)
            .unwrap();
    let pending = read.media().target().connection.connection_id.clone();
    drop(read);
    let c = m.f.change_fixture();
    let floor = replacement_lineage::floor(&c, m.sources[0].connection_id())
        .unwrap()
        .unwrap();
    assert_eq!(floor.record, parent);
    assert_eq!(
        replacement_lineage::floor(&c, &pending).err().unwrap().code,
        "forbidden",
        "an unsealed descendant must retain its real private ancestor's restriction"
    );
    // Model the existing restoration scalar inside a rollback-only isolated
    // metadata control. This is not a return/media receipt or an authority grant.
    c.execute_batch("SAVEPOINT cached_lineage_floor").unwrap();
    assert_eq!(c.execute("UPDATE native_private_lifetimes SET restored_at=?2 WHERE operation_record_id=?1 AND restored_at IS NULL", params![parent, crate::now()]).unwrap(), 1);
    assert!(replacement_lineage::floor(&c, m.sources[0].connection_id())
        .unwrap()
        .is_none());
    assert!(
        replacement_lineage::floor(&c, &pending).unwrap().is_none(),
        "compiled ancestry must execute fresh rows after the actual floor changes"
    );
    c.execute_batch("ROLLBACK TO cached_lineage_floor; RELEASE cached_lineage_floor")
        .unwrap();
    assert_eq!(
        replacement_lineage::floor(&c, &pending).err().unwrap().code,
        "forbidden"
    );
    assert_eq!(
        replacement_lineage::floor(&c, m.sources[0].connection_id())
            .unwrap()
            .unwrap()
            .record,
        parent
    );
    drop(c);
    let target = complete(&m, &parent);
    assert_private(&m, &target);
    let c = m.f.change_fixture();
    assert_eq!(
        replacement_lineage::floor(&c, target.connection_id())
            .unwrap()
            .unwrap()
            .record,
        parent
    );
    assert_eq!(
        c.execute(
            "UPDATE credentials SET revoked=1 WHERE id=?1",
            [&m.target_request.credentials[0]]
        )
        .unwrap(),
        1
    );
    // Restriction metadata may remain, but its cached SQL never grants current
    // target authentication after the original credential is revoked.
    assert_eq!(
        replacement_lineage::floor(&c, target.connection_id())
            .unwrap()
            .unwrap()
            .record,
        parent
    );
    drop(c);
    assert_eq!(
        m.f.store
            .try_native_media_read(&target, Some(&m.sources[1]))
            .err()
            .unwrap()
            .code,
        "unauthorized"
    );
    assert!(m
        .f
        .store
        .try_native_media_read(&m.sources[1], Some(&target))
        .is_err());
}

#[test]
fn private_successor_cached_ancestry_terminates_corrupt_cycle_without_private_fallback() {
    let (m, parent) = private_scene();
    let first = complete(&m, &parent);
    let m = second_scene(m, first.clone());
    let read =
        m.f.store
            .try_native_replacement_scene_read(&m.origin, &m.sources)
            .unwrap();
    let pending = read.media().target().connection.connection_id.clone();
    drop(read);
    let before = lineage_cache_counts(&m);
    let c = m.f.change_fixture();
    assert_eq!(
        replacement_lineage::floor(&c, &pending).err().unwrap().code,
        "forbidden"
    );
    let foreign_keys: u64 = c
        .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
        .unwrap();
    let deferred_before: u64 = c
        .query_row("PRAGMA defer_foreign_keys", [], |r| r.get(0))
        .unwrap();
    assert_eq!(foreign_keys, 1);
    assert_eq!(deferred_before, 0);
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| r
            .get::<_, u64>(
            0
        ))
        .unwrap(),
        0
    );
    c.execute_batch("SAVEPOINT corrupt_lineage_cycle").unwrap();
    // Both production defenses reject this unpublished candidate edge. Remove
    // only the trigger and defer only this rollback-only transaction's FK check
    // to inspect intentionally corrupt ancestry; this is never a valid state.
    let trigger = c
        .execute(
            "UPDATE operations SET connection_id=?2 WHERE record_id=?1",
            params![first.offer_record_id(), pending],
        )
        .unwrap_err();
    assert!(
        matches!(trigger, rusqlite::Error::SqliteFailure(_, Some(ref message))
        if message == "operation intent is immutable")
    );
    c.execute_batch("DROP TRIGGER operation_intent_immutable")
        .unwrap();
    let foreign_key = c
        .execute(
            "UPDATE operations SET connection_id=?2 WHERE record_id=?1",
            params![first.offer_record_id(), pending],
        )
        .unwrap_err();
    assert!(
        matches!(foreign_key, rusqlite::Error::SqliteFailure(ref error, _)
        if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
    );
    assert!(!c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM connections WHERE id=?1)",
            [&pending],
            |r| r.get::<_, bool>(0)
        )
        .unwrap());
    let operation_rowid: i64 = c
        .query_row(
            "SELECT rowid FROM operations WHERE record_id=?1",
            [first.offer_record_id()],
            |r| r.get(0),
        )
        .unwrap();
    // The real operations schema has both connection_id -> connections.id
    // and (connection_id, session_id) -> connections.(id, session_id). Derive
    // their actual SQLite FK IDs; no unrelated violation may be normalized.
    let mut connection_fks = std::collections::BTreeMap::<i64, Vec<(String, String)>>::new();
    let mut foreign_key_statement = c.prepare(
        "SELECT id, \"from\", \"to\" FROM pragma_foreign_key_list('operations') WHERE \"table\"='connections' ORDER BY id,seq",
    ).unwrap();
    for row in foreign_key_statement
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .unwrap()
    {
        let (id, from, to) = row.unwrap();
        connection_fks.entry(id).or_default().push((from, to));
    }
    drop(foreign_key_statement);
    let mut columns = connection_fks.values().cloned().collect::<Vec<_>>();
    columns.sort();
    let expected_columns = vec![
        vec![("connection_id".to_owned(), "id".to_owned())],
        vec![
            ("connection_id".to_owned(), "id".to_owned()),
            ("session_id".to_owned(), "session_id".to_owned()),
        ],
    ];
    assert_eq!(
        columns, expected_columns,
        "unexpected operation connection constraints"
    );
    let expected_violations = connection_fks
        .keys()
        .map(|id| {
            (
                "operations".to_owned(),
                Some(operation_rowid),
                "connections".to_owned(),
                *id,
            )
        })
        .collect::<Vec<_>>();
    c.execute_batch("PRAGMA defer_foreign_keys=ON").unwrap();
    assert_eq!(
        c.execute(
            "UPDATE operations SET connection_id=?2 WHERE record_id=?1",
            params![first.offer_record_id(), pending],
        )
        .unwrap(),
        1
    );
    let mut check = c.prepare(
        "SELECT \"table\", rowid, parent, fkid FROM pragma_foreign_key_check ORDER BY \"table\",rowid,parent,fkid",
    ).unwrap();
    let violations = check
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    drop(check);
    assert_eq!(
        violations, expected_violations,
        "only this exact operation row's two declared connection FKs may be deferred"
    );
    // second -> first -> second has no remaining floor in the cycle. UNION
    // terminates; absence is only metadata and cannot validate the corrupted
    // first successor's retained private capture or manufacture an IO permit.
    assert!(replacement_lineage::floor(&c, &pending).unwrap().is_none());
    assert_eq!(
        replacement_lineage::floor(&c, first.connection_id())
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    c.execute_batch("ROLLBACK TO corrupt_lineage_cycle; RELEASE corrupt_lineage_cycle")
        .unwrap();
    assert_eq!(
        c.query_row("PRAGMA foreign_keys", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        foreign_keys
    );
    assert_eq!(
        c.query_row("PRAGMA defer_foreign_keys", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        deferred_before
    );
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| r
            .get::<_, u64>(
            0
        ))
        .unwrap(),
        0,
        "rollback must restore clean FK state before any normal projection"
    );
    let restored_trigger = c
        .execute(
            "UPDATE operations SET connection_id=?2 WHERE record_id=?1",
            params![first.offer_record_id(), pending],
        )
        .unwrap_err();
    assert!(
        matches!(restored_trigger, rusqlite::Error::SqliteFailure(_, Some(ref message))
        if message == "operation intent is immutable"),
        "rollback must restore the exact original operation-identity trigger"
    );
    assert_eq!(
        replacement_lineage::floor(&c, &pending).err().unwrap().code,
        "forbidden"
    );
    assert_eq!(
        replacement_lineage::floor(&c, first.connection_id())
            .unwrap()
            .unwrap()
            .record,
        parent
    );
    drop(c);
    assert_eq!(lineage_cache_counts(&m), before);
    assert_private(&m, &first);
}
