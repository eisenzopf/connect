//! Controlled native plans/observations exercise custody; no Core media is run.
pub(super) fn fixture() -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    connect_protocol::transitions::TransitionCommand,
    NativeConsultationOrigin,
) {
    fixture_with_deadline(None)
}
/// Only a person can be consulted without a private provider context.
fn people() -> Fixture {
    use connect_protocol::provisioning::IdentityKind;
    Fixture::with_identity_kinds(
        vec!["audio".into(), "video".into()],
        [IdentityKind::Ai, IdentityKind::Human, IdentityKind::System],
    )
}
fn fixture_with_deadline(
    ttl: Option<i64>,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    connect_protocol::transitions::TransitionCommand,
    NativeConsultationOrigin,
) {
    let (f, mut sources, command, origin) =
        super::consultation_reads::fixture_with_deadline(people(), false, 3, ttl);
    // Current custody requires a freshly registered, muted private physical leg.
    // Retire the controlled old public slot instead of adopting it as private.
    f.retire_offer(&sources[2]);
    sources[2] = super::consultation_audiences::candidate(&f, &origin);
    (f, sources, command, origin)
}
use super::*;
use crate::{
    NativeConsultationApplied, NativeConsultationAttempt, NativeConsultationLease,
    NativeConsultationOrigin, NativeMediaOrigin,
};
use connect_protocol::transitions::{EffectState, OperationAction, OperationState};
use std::sync::Arc;
#[path = "consultation_attempts/crashes.rs"]
mod crashes;
#[path = "consultation_attempts/refused.rs"]
mod refused;
fn plan(sources: &[Arc<NativeMediaOrigin>], origin: &NativeConsultationOrigin) -> Value {
    let (p, r, c) = (
        sources[0].runtime_connection_id(),
        sources[1].runtime_connection_id(),
        sources[2].runtime_connection_id(),
    );
    json!({"operation_id":origin.record_id(),"audience_revision":0,"private_connections":[p,c],"receivers":{p:[c],c:[p],r:[]},"activate_muted":c,"expected_receiver_revisions":{p:1,r:1,c:2},"future":{"preserved":true}})
}
fn observed(plan: &Value) -> Value {
    let revisions = plan["expected_receiver_revisions"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(id, v)| (id.clone(), json!(v.as_u64().unwrap() + 1)))
        .collect::<serde_json::Map<_, _>>();
    json!({"operation_id":plan["operation_id"],"audience_revision":1,"receiver_revisions":revisions,"restored":false,"departed_connections":[],"participant_handoff":null,"participant_replacement":null})
}
fn prepare(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    origin: &NativeConsultationOrigin,
) -> NativeConsultationLease {
    let read = f
        .store
        .try_native_consultation_read(
            origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()],
        )
        .unwrap();
    f.store
        .prepare_native_consultation(read, plan(sources, origin))
        .unwrap()
        .unwrap()
}
fn begin(f: &Fixture, lease: NativeConsultationLease) -> NativeConsultationAttempt {
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    assert!(read.current());
    drop(read);
    attempt
}
pub(super) fn capture(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    origin: &NativeConsultationOrigin,
) -> NativeConsultationApplied {
    begin(f, prepare(f, sources, origin))
        .applied(
            (observed(&plan(sources, origin))).clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(
                &(observed(&plan(sources, origin))),
            ),
        )
        .unwrap()
}
fn status(f: &Fixture) -> connect_protocol::transitions::OperationRecord {
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: "native-consultation".into(),
            },
        )
        .unwrap()
}

impl Store {
    /// Keep the exact signed sources and the issued attempt live while
    /// testing recovery of a possible submission. No media callback runs.
    pub(crate) fn with_submitted_consultation_for_test(
        check: impl FnOnce(
            &Store,
            &str,
            crate::PeerAuthorityRequest,
            connect_protocol::transitions::OperationRecord,
            NativeConsultationAttempt,
        ),
    ) {
        let (f, sources, command, origin) = fixture_with_deadline(Some(5));
        let attempt = begin(&f, prepare(&f, &sources, &origin));
        let pending = status(&f);
        assert_eq!(pending.expires_at, Some(attempt.expires_at()));
        assert_eq!(pending.effects.len(), 1);
        assert_eq!(pending.effects[0].state, EffectState::Submitting);
        assert_eq!(pending.effects[0].attempt, 1);
        let mut read = f.enrolled_request(0, "consult-0");
        read.command = crate::PeerCommand::Operation(crate::PeerOperationClaim {
            action: OperationAction::Get {
                operation_id: command.operation_id,
            },
            conversation_id: Some(command.conversation_id),
            session_id: Some(command.session_id),
            connection_id: command.connection_id,
        });
        check(&f.store, &f.admin, read, pending, attempt);
    }
}

#[test]
fn stopped_native_preparation_releases_only_primary_floor_and_never_authorizes_a_retry() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let proof = lease.preparation();
    assert!(
        f.store
            .try_native_media_read(&sources[0], None)
            .unwrap()
            .target()
            .publication_suspended
    );
    assert!(f
        .store
        .try_native_media_read(&sources[0], Some(&sources[1]))
        .is_err());
    assert!(f
        .store
        .settle_native_consultation_preparation(&proof)
        .unwrap());
    assert!(!f
        .store
        .settle_native_consultation_preparation(&proof)
        .unwrap());
    let result = status(&f);
    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(result.effects[0].state, EffectState::Cancelled);
    assert!(f.store.native_consultation_attempt_read(&lease).is_err());
    let c = f.store.connection().unwrap();
    assert!(
        crate::connection_control::private_consultation::private_partner(
            &c,
            sources[0].connection_id()
        )
        .unwrap()
        .is_none()
    );
    assert!(
        crate::connection_control::private_consultation::private_partner(
            &c,
            sources[2].connection_id()
        )
        .unwrap()
        .is_some()
    );
    let facts:(bool,u64)=c.query_row("SELECT n.started,e.attempt FROM issued_native_consultations n JOIN issued_consultation_effects e ON e.id=n.effect_id WHERE n.operation_record_id=?1",[origin.record_id()],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(facts, (false, 0));
    drop(c);
    assert!(
        !f.store
            .try_native_media_read(&sources[0], Some(&sources[1]))
            .unwrap()
            .target()
            .publication_suspended
    );
    assert!(f
        .store
        .try_native_media_read(&sources[2], Some(&sources[1]))
        .is_err());
}

#[test]
fn preparation_settlement_receipt_cannot_cancel_a_possible_native_submission() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let proof = lease.preparation();
    let attempt = begin(&f, lease);
    let before = status(&f);
    assert!(!f
        .store
        .settle_native_consultation_preparation(&proof)
        .unwrap());
    assert_eq!(status(&f), before);
    assert!(f
        .store
        .try_native_media_read(&sources[0], Some(&sources[1]))
        .is_err());
    f.store.native_consultation_uncertain(attempt).unwrap();
    assert!(!f
        .store
        .settle_native_consultation_preparation(&proof)
        .unwrap());
    assert_eq!(status(&f).state, OperationState::Unknown);
}

#[test]
fn unstarted_settlement_keeps_no_execution_grant_and_refuses_another_store() {
    let (f, sources, command, _) = fixture();
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let key = f
        .store
        .issue(&owner.identity_id, owner.scope, crate::now() + 600)
        .unwrap()
        .id;
    let origin = f.store.native_consultation_origin(&key, command).unwrap();
    let lease = prepare(&f, &sources, &origin);
    let proof = lease.preparation();
    let (other, _, _, _) = fixture();
    assert!(other
        .store
        .settle_native_consultation_preparation(&proof)
        .is_err());
    // The execution credential is independent of every physical media key.
    f.revoke_key(&key);
    assert!(f.store.native_consultation_attempt_read(&lease).is_err());
    assert!(f
        .store
        .settle_native_consultation_preparation(&proof)
        .unwrap());
    assert_eq!(status(&f).state, OperationState::Failed);
    assert!(f
        .store
        .try_native_media_read(&sources[0], Some(&sources[1]))
        .is_ok());
}

#[test]
fn unstarted_settlement_rolls_back_recording_failure_and_retries_only_metadata() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let proof = lease.preparation();
    f.fail_native_facts();
    assert!(f
        .store
        .settle_native_consultation_preparation(&proof)
        .is_err());
    let before = status(&f);
    assert_eq!(before.state, OperationState::Preparing);
    assert_eq!(before.effects[0].state, EffectState::Prepared);
    assert!(
        f.store
            .try_native_media_read(&sources[0], None)
            .unwrap()
            .target()
            .publication_suspended
    );
    f.restore_native_facts();
    assert!(f
        .store
        .settle_native_consultation_preparation(&proof)
        .unwrap());
    assert_eq!(status(&f).state, OperationState::Failed);
    assert!(f.store.native_consultation_attempt_read(&lease).is_err());
}

#[test]
fn stopped_preparation_floor_change_waits_for_existing_packet_authority() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let proof = lease.preparation();
    let held = f.store.try_native_media_read(&sources[0], None).unwrap();
    assert!(held.target().publication_suspended);
    let f = Arc::new(f);
    let worker = f.clone();
    let (entered, ready) = std::sync::mpsc::channel();
    let (finished, result) = std::sync::mpsc::channel();
    let job = std::thread::spawn(move || {
        entered.send(()).unwrap();
        finished
            .send(worker.store.settle_native_consultation_preparation(&proof))
            .unwrap();
    });
    ready
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    assert!(matches!(
        result.recv_timeout(std::time::Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(held.current());
    assert!(
        crate::connection_control::private_consultation::private_partner(
            &f.store.connection().unwrap(),
            sources[0].connection_id()
        )
        .unwrap()
        .is_some()
    );
    drop(held);
    assert!(result
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap()
        .unwrap());
    job.join().unwrap();
    assert_eq!(status(&f).state, OperationState::Failed);
}
#[test]
fn native_consultation_exact_plan_precedes_one_attempt_without_broad_worker_permissions() {
    let (f, sources, _, origin) = fixture();
    assert!(!f
        .store
        .revalidate(&f.keys[0])
        .unwrap()
        .permits("operation.execute"));
    let lease = prepare(&f, &sources, &origin);
    let replay = prepare(&f, &sources, &origin);
    assert_eq!(lease.plan().unwrap(), plan(&sources, &origin));
    let prepared = status(&f);
    assert_eq!(prepared.state, OperationState::Preparing);
    assert_eq!(prepared.effects.len(), 1);
    assert_eq!(prepared.effects[0].attempt, 0);
    assert_eq!(prepared.effects[0].correlation_key, origin.record_id());
    let read = f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()],
        )
        .unwrap();
    let mut changed = plan(&sources, &origin);
    changed["audience_revision"] = json!(2);
    assert_eq!(
        f.store
            .prepare_native_consultation(read, changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    let attempt = begin(&f, lease);
    let read = f.store.native_consultation_attempt_read(&replay).unwrap();
    assert_eq!(
        f.store
            .begin_native_consultation(replay, read)
            .err()
            .unwrap()
            .code,
        "reconciliation-required"
    );
    let pending = status(&f);
    assert_eq!(pending.effects[0].attempt, 1);
    assert_eq!(pending.effects[0].state, EffectState::Submitting);
    assert!(f
        .store
        .claim_transition(&f.admin, "native-consultation", 60)
        .unwrap()
        .is_none());
    assert!(f
        .store
        .observe_transition_effect(
            &f.admin,
            "native-consultation",
            &pending.effects[0].id,
            "native-consultation",
            "fake-native-confirmation",
            1,
            EffectState::Confirmed,
            None
        )
        .is_err());
    let receipt = attempt
        .applied(
            (observed(&plan(&sources, &origin))).clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(
                &(observed(&plan(&sources, &origin))),
            ),
        )
        .unwrap();
    let applied = f
        .store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    assert_eq!(applied.state, OperationState::Preparing);
    assert!(applied.result.is_none());
    assert_eq!(applied.effects[0].state, EffectState::Confirmed);
    // Applied audience is not consulting audio readiness or overall completion.
    assert_eq!(
        f.store
            .record_native_consultation_applied(&receipt)
            .unwrap(),
        applied
    );
}
#[test]
fn native_consultation_plan_cannot_include_remote_private_audio_or_activate_the_public_primary() {
    for change in [0, 1, 2, 3] {
        let (f, sources, _, origin) = fixture();
        let mut p = plan(&sources, &origin);
        match change {
            0 => {
                p["receivers"][sources[1].runtime_connection_id()] =
                    json!([sources[0].runtime_connection_id()])
            }
            1 => p["activate_muted"] = json!(sources[0].runtime_connection_id()),
            2 => p["private_connections"] = json!([sources[0].runtime_connection_id()]),
            _ => p["expected_receiver_revisions"] = json!({}),
        }
        let read = f
            .store
            .try_native_consultation_read(
                &origin,
                &sources[1],
                &[sources[0].clone(), sources[2].clone()],
            )
            .unwrap();
        assert!(f.store.prepare_native_consultation(read, p).is_err());
        assert!(status(&f).effects.is_empty());
    }
}
#[test]
fn native_consultation_captured_application_recovers_recording_failure_and_late_cancel_without_old_readers(
) {
    let (f, sources, _, origin) = fixture();
    let receipt = capture(&f, &sources, &origin);
    let before = status(&f);
    let applied_count = || -> u64 {
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM durable_journal_facts
             WHERE subject_kind=?1 AND json_extract(CAST(body AS TEXT),'$.data.origin.id')=?2
               AND json_type(CAST(body AS TEXT),'$.data.change.applied')='text'",
                rusqlite::params![
                    connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION,
                    origin.record_id()
                ],
                |row| row.get(0),
            )
            .unwrap()
    };
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER refuse_consult_record BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind={} AND json_extract(CAST(NEW.body AS TEXT),'$.data.origin.id')='{}'
          AND json_type(CAST(NEW.body AS TEXT),'$.data.change.applied')='text'
         BEGIN SELECT RAISE(ABORT,'controlled record failure'); END;",
            connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION,
            origin.record_id()
        ))
        .unwrap();
    assert!(f
        .store
        .record_native_consultation_applied(&receipt)
        .is_err());
    assert_eq!(applied_count(), 0);
    assert_eq!(status(&f), before);
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "role-during-consult-recording".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(3),
                    action: Action::Role {
                        participant_id: f.pids[0].clone(),
                        role: "observer".into(),
                    },
                },
            },
        )
        .unwrap();
    // Only the captured media observation failed. A later cancel must still be authoritative.
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_consult_record")
        .unwrap();
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-native-consult".into(),
                target_operation_id: "native-consultation".into(),
                reason: None,
            },
        )
        .unwrap();
    let cancelled = status(&f);
    assert_eq!(cancelled.state, OperationState::Preparing);
    assert!(cancelled.cancel_requested);
    let result = f
        .store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    assert_eq!(result.state, OperationState::Preparing);
    assert_eq!(result.effects.len(), 1);
    assert_eq!(result.effects[0].attempt, 1);
    assert_eq!(result.effects[0].state, EffectState::Confirmed);
    assert_eq!(
        f.store
            .record_native_consultation_applied(&receipt)
            .unwrap(),
        result
    );
    assert_eq!(applied_count(), 1);
    let c = f.store.connection().unwrap();
    assert_eq!(
        runtime_session_on(&c, "session").session.topology_revision,
        4
    );
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM current_native_connections WHERE state='ready'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        3
    );
}
#[test]
fn native_consultation_restart_distinguishes_unstarted_from_possible_native_application() {
    for started in [false, true] {
        let (f, sources, _, origin) = fixture();
        let lease = prepare(&f, &sources, &origin);
        let receipt = if started {
            Some(
                begin(&f, lease)
                    .applied(
                        (observed(&plan(&sources, &origin))).clone(),
                        crate::native_stream_projection::unchanged_audience_metadata_for_test(
                            &(observed(&plan(&sources, &origin))),
                        ),
                    )
                    .unwrap(),
            )
        } else {
            drop(lease);
            None
        };
        let path = f.store.path().to_path_buf();
        let key = f.keys[0].clone();
        let Fixture {
            _dir,
            store,
            offers,
            _session_host,
            ..
        } = f;
        drop(offers);
        drop(store);
        // The test Session host's reader also holds this installation.
        let saved = _session_host.unwrap().stop_for_restart();
        let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let _host = successor.restored_session_host_for_test(saved, &key);
        let state = successor
            .execute_operation_action(
                &key,
                OperationAction::Get {
                    operation_id: "native-consultation".into(),
                },
            )
            .unwrap();
        assert_eq!(
            state.state,
            if started {
                OperationState::Unknown
            } else {
                OperationState::Failed
            }
        );
        assert_eq!(state.effects[0].attempt, if started { 1 } else { 0 });
        assert_eq!(
            state.effects[0].state,
            if started {
                EffectState::Unknown
            } else {
                EffectState::Cancelled
            }
        );
        if let Some(receipt) = receipt {
            assert!(successor
                .record_native_consultation_applied(&receipt)
                .is_err());
        }
        drop(successor);
        drop(_dir);
    }
}
/// The server stops after it recorded the switch, and before it recorded that
/// the consultation is complete. The journal knows what happened.
#[test]
fn a_recorded_switch_completes_its_consultation_after_a_restart() {
    let (f, sources, _, origin) = fixture();
    let receipt = capture(&f, &sources, &origin);
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    drop(receipt);
    let key = f.keys[0].clone();
    let revision = f.runtime_session().session.topology_revision;
    let next = f.restart();
    let get = || OperationAction::Get {
        operation_id: origin.request().operation_id.clone(),
    };
    let ended = next.store.execute_operation_action(&key, get()).unwrap();
    assert_eq!(ended.state, OperationState::Completed);
    assert_eq!(ended.problem, None);
    assert_eq!(ended.effects[0].state, EffectState::Confirmed);
    let result: connect_protocol::transitions::TransitionCompletion =
        serde_json::from_value(ended.result.clone().unwrap()).unwrap();
    let mut retained = vec![sources[0].connection_id(), sources[1].connection_id()];
    retained.sort();
    assert_eq!(result.retained_connection_ids, retained);
    assert_eq!(result.admitted_connection_ids.len(), 1);
    assert_eq!(result.session_revision, revision);
    // It is read again as it was saved, and gives nobody their audio back.
    let again = next.store.execute_operation_action(&key, get()).unwrap();
    assert_eq!(again, ended);
    for source in &sources {
        assert!(next.store.try_native_media_read(source, None).is_err());
    }
}
#[test]
fn native_consultation_engine_error_is_unknown_and_cannot_be_observed_through_generic_provider_hooks(
) {
    let (f, sources, _, origin) = fixture();
    let attempt = begin(&f, prepare(&f, &sources, &origin));
    f.store.native_consultation_uncertain(attempt).unwrap();
    let state = status(&f);
    assert_eq!(state.state, OperationState::Unknown);
    assert_eq!(state.effects[0].state, EffectState::Unknown);
    assert!(f
        .store
        .claim_transition_cleanup(&f.admin, "native-consultation", 60)
        .is_err());
    assert!(f
        .store
        .inspect_transition_for_cleanup(&f.admin, origin.record_id())
        .is_err());
    assert!(f
        .store
        .record_transition_evidence(
            &f.admin,
            "native-consultation",
            "fake-native-evidence",
            crate::EvidenceSource::LocalState,
            connect_protocol::transitions::ReconcileOutcome::Cancelled,
            None
        )
        .is_err());
}
#[test]
fn native_consultation_application_observation_must_match_every_pinned_receiver_revision() {
    for field in ["operation", "audience", "receiver", "restored"] {
        let (f, sources, _, origin) = fixture();
        let attempt = begin(&f, prepare(&f, &sources, &origin));
        let mut o = observed(&plan(&sources, &origin));
        match field {
            "operation" => o["operation_id"] = json!("another-record"),
            "audience" => o["audience_revision"] = json!(3),
            "receiver" => o["receiver_revisions"][sources[1].runtime_connection_id()] = json!(1),
            _ => o["restored"] = json!(true),
        }
        assert!(attempt
            .applied(
                (o).clone(),
                crate::native_stream_projection::unchanged_audience_metadata_for_test(&(o))
            )
            .is_err());
        assert_eq!(status(&f).effects[0].state, EffectState::Submitting);
    }
}

#[test]
fn native_consultation_scene_fences_outside_routes_without_issuing_private_receive_views() {
    let (f, sources, _, origin) = fixture();
    let outside = super::consultation_reads::ready(&f, 3);
    assert!(f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()]
        )
        .is_err());
    let read = f
        .store
        .try_native_consultation_scene_read(
            &origin,
            &crate::ConsultationMediaOrigin::Native(sources[1].clone()),
            &[sources[0].clone(), sources[2].clone()]
                .into_iter()
                .map(crate::ConsultationMediaOrigin::Native)
                .collect::<Vec<_>>(),
            &[outside.clone()],
            &[],
        )
        .unwrap();
    assert!(read.media(outside.connection_id(), None).is_some());
    assert!(read
        .media(outside.connection_id(), Some(sources[0].connection_id()))
        .is_none());
    let mut p = plan(&sources, &origin);
    p["expected_receiver_revisions"][outside.runtime_connection_id()] = json!(1);
    let lease = f
        .store
        .prepare_native_consultation(read, p.clone())
        .unwrap()
        .unwrap();
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    let receipt = attempt
        .applied(
            (observed(&p)).clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&(observed(&p))),
        )
        .unwrap();
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT connect_observed_stream_v1(id,generation,observed_runtime_id,
                json_extract(readiness_json,'$.stream_revision')) FROM current_native_connections WHERE id=?1",
            [outside.connection_id()],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM current_native_connections WHERE state='ready'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        4
    );
}
#[test]
fn native_consultation_cancel_before_begin_and_changed_receiver_revision_never_issue_an_attempt() {
    for cancel in [true, false] {
        let (f, sources, _, origin) = fixture();
        let lease = prepare(&f, &sources, &origin);
        if cancel {
            f.store
                .execute_operation_action(
                    &f.keys[0],
                    OperationAction::Cancel {
                        operation_id: "cancel-before-native-begin".into(),
                        target_operation_id: "native-consultation".into(),
                        reason: None,
                    },
                )
                .unwrap();
        } else {
            // The receiver's physical slot moves to its next revision.
            f.retire_offer(&sources[2]);
        }
        // State changes happen before final current admission. An active
        // read cannot be upgraded or used to write through its own fence.
        if let Ok(read) = f.store.native_consultation_attempt_read(&lease) {
            assert!(f.store.begin_native_consultation(lease, read).is_err());
        }
        let state = status(&f);
        assert_eq!(state.effects[0].attempt, 0);
        assert_eq!(
            state.effects[0].state,
            if cancel {
                EffectState::Cancelled
            } else {
                EffectState::Prepared
            }
        );
        let c = f.store.connection().unwrap();
        assert_eq!(
            c.query_row(
                "SELECT started FROM issued_native_consultations WHERE operation_record_id=?1",
                [origin.record_id()],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
    }
}
#[test]
fn native_consultation_historical_application_uses_original_epoch_and_never_revives_removed_routes()
{
    use connect_protocol::membership::{MembershipAction, MembershipOutcome, MembershipRequest};
    let (f, sources, _, origin) = fixture();
    let receipt = capture(&f, &sources, &origin);
    let manager = f
        .store
        .issue(
            &f.store.revalidate(&f.keys[1]).unwrap().identity_id,
            Scope::operator(),
            crate::now() + 600,
        )
        .unwrap()
        .id;
    let revision = f
        .store
        .membership_snapshot(&manager, &f.cid)
        .unwrap()
        .revision;
    let MembershipOutcome::Participant { revision, .. } = f
        .store
        .execute_membership(
            &manager,
            MembershipRequest {
                operation_id: "remove-consult-owner".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: MembershipAction::Remove {
                    participant_id: f.pids[0].clone(),
                    reason: Some("controlled removal after capture".into()),
                },
            },
        )
        .unwrap()
    else {
        panic!()
    };
    // The grant is fenced immediately, independently of physical cleanup.
    // This controlled host has no engine to return a retirement signal.
    // Supply the exact retained lease observation, as the real adapter does.
    assert!(f
        .store
        .authorize_session_binding(&f.keys[0], &origin.request().session_id)
        .is_err());
    assert!(f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()]
        )
        .is_err());
    f.retire_offer(&sources[0]);
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let MembershipOutcome::Participant { participant, .. } = f
        .store
        .execute_membership(
            &manager,
            MembershipRequest {
                operation_id: "readmit-consult-owner".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: MembershipAction::Add {
                    identity_id: identity,
                    kind: IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(participant.membership_epoch, 2);
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    assert!(f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: "native-consultation".into()
            }
        )
        .is_err());
    let c = f.store.connection().unwrap();
    // A historical observation belongs to the issuing epoch. A newer
    // appearance of the same identity must not inherit its delivery.
    assert_eq!(c.query_row(
        "SELECT d.membership_epoch FROM durable_journal_facts f JOIN durable_journal_deliveries d
            ON d.seq=f.seq AND d.recipient_k=f.actor_k
         WHERE f.subject_kind=?1 AND json_extract(CAST(f.body AS TEXT),'$.data.origin.id')=?2
            AND json_type(CAST(f.body AS TEXT),'$.data.change.applied')='text'",
        rusqlite::params![connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION, origin.record_id()],
        |r| r.get::<_,u64>(0),
    ).unwrap(), 1);
    assert_eq!(
        c.query_row(
            "SELECT state FROM current_native_connections WHERE id=?1",
            [sources[0].connection_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "retired"
    );
    assert_eq!(
        c.query_row(
            "SELECT generation FROM current_native_connections WHERE id=?1",
            [sources[0].connection_id()],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        2
    );
}

#[test]
fn native_consultation_administration_inspection_preserves_live_foreign_attempt_custody() {
    for started in [false, true] {
        let (f, sources, _, origin) = fixture();
        let lease = prepare(&f, &sources, &origin);
        let attempt = if started {
            Some(begin(&f, lease))
        } else {
            drop(lease);
            None
        };
        let before = status(&f);
        let administration = Store::open_administration(f.store.path(), Limits::default()).unwrap();
        let read = administration
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Get {
                    operation_id: "native-consultation".into(),
                },
            )
            .unwrap();
        assert_eq!(read, before);
        assert_eq!(administration.recover_transition_work(100).unwrap(), 0);
        assert_eq!(status(&f), before);
        assert!(administration
            .native_consultation_origin(
                &f.keys[0],
                connect_protocol::transitions::TransitionCommand {
                    payload_extensions: Default::default(),
                    operation_id: "native-consultation".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    connection_id: origin.request().connection_id.clone(),
                    expected_revision: 3,
                    intent: origin.request().intent.clone()
                }
            )
            .is_err());
        drop(administration);
        if let Some(attempt) = attempt {
            f.store.native_consultation_uncertain(attempt).unwrap();
        }
    }
}

#[test]
fn native_consultation_decoded_progress_requires_applied_custody_and_records_once_without_completion(
) {
    let (f, sources, _, origin) = fixture();
    let receipt = capture(&f, &sources, &origin);
    assert!(f
        .store
        .record_native_consultation_decoded(&receipt)
        .is_err());
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    let record = status(&f);
    assert_eq!(record.state, OperationState::Preparing);
    assert!(record.result.is_none());
    assert!(f.store.connection().unwrap().query_row("SELECT decoded_audio_observed FROM issued_native_consultations WHERE operation_record_id=?1",[origin.record_id()],|r|r.get::<_,bool>(0)).unwrap());
    let before = (f.count("journal"), f.count("operation_effects"));
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    assert_eq!(before, (f.count("journal"), f.count("operation_effects")));
    let other = Fixture::new();
    assert!(other
        .store
        .record_native_consultation_decoded(&receipt)
        .is_err());
    assert!(f
        .change_fixture()
        .execute(
            "UPDATE issued_native_consultations SET decoded_audio_observed=0 WHERE operation_record_id=?1",
            [origin.record_id()]
        )
        .is_err());
}

#[test]
fn native_consultation_actual_media_failure_preserves_applied_effect_and_records_original_cause_once(
) {
    let (f, sources, _, origin) = fixture();
    let receipt = capture(&f, &sources, &origin);
    assert!(f
        .store
        .record_native_consultation_interrupted(&receipt, "remote-ended")
        .is_err());
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    f.store
        .record_native_consultation_interrupted(&receipt, "remote-ended")
        .unwrap();
    // The switch happened. What became of the talk is recorded beside it.
    let record = status(&f);
    assert_eq!(record.state, OperationState::Preparing);
    assert_eq!(record.effects[0].state, EffectState::Confirmed);
    let before = f.count("journal");
    f.store
        .record_native_consultation_interrupted(&receipt, "remote-ended")
        .unwrap();
    assert_eq!(f.count("journal"), before);
    assert!(f
        .store
        .record_native_consultation_interrupted(&receipt, "timeout")
        .is_err());
    assert!(f
        .store
        .record_native_consultation_interrupted(&receipt, "provider-says-success")
        .is_err());
    let c = f.store.connection().unwrap();
    let failure =
        || {
            c.query_row(
        "SELECT media_failure FROM issued_native_consultations WHERE operation_record_id=?1",
        [origin.record_id()], |row| row.get::<_, String>(0),
    ).unwrap()
        };
    assert_eq!(failure(), "remote-ended");
    assert!(c.execute("UPDATE issued_native_consultations SET media_failure=NULL WHERE operation_record_id=?1",[origin.record_id()]).is_err());
    assert_eq!(failure(), "remote-ended");
    drop(c);
    let done = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(done.state, OperationState::Completed);
}

#[test]
fn the_pairs_audio_follows_the_recorded_switch_and_nothing_else_does() {
    use crate::connection_control::private_consultation::active;
    for (reason, heard) in [
        ("timeout", true),
        ("cancelled", true),
        ("primary-ended", false),
        ("consultant-ended", false),
        ("already-restored", false),
        ("native-confirmation-lost", false),
    ] {
        let (f, sources, _, origin) = fixture();
        let receipt = capture(&f, &sources, &origin);
        let read = |switched: bool| {
            let c = f.store.connection().unwrap();
            let record = origin.record_id();
            if switched {
                active::current_switched(&f.store, &c, record)
            } else {
                active::current_installed(&f.store, &c, record)
            }
            .map(|pair| pair.is_some())
        };
        // Core's own word about the switch is not its record.
        assert!(!read(true).unwrap());
        f.store
            .record_native_consultation_applied(&receipt)
            .unwrap();
        assert!(read(true).unwrap());
        // Moving a device still needs the completed consultation.
        assert!(!read(false).unwrap());
        f.store
            .record_native_consultation_interrupted(&receipt, reason)
            .unwrap();
        assert_eq!(read(true).unwrap_or(false), heard, "{reason}");
        assert!(!read(false).unwrap_or(false), "{reason}");
    }
}

#[test]
fn consultation_begin_drains_original_reader_and_pins_current_cut_without_extending_deadline() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let cutoff = read.expires_at();
    let alias = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (entered, waiting) = std::sync::mpsc::channel();
    let (result, waited, blocked) = std::thread::scope(|scope| {
        let store = &f.store;
        let owner = scope.spawn(move || {
            crate::authority_fences::with_waited_lock_probe(
                move || {
                    let _ = entered.send(());
                },
                || store.begin_native_consultation(lease, read),
            )
        });
        let waited = waiting
            .recv_timeout(std::time::Duration::from_secs(1))
            .is_ok();
        let blocked = !owner.is_finished();
        drop(alias);
        (owner.join().unwrap(), waited, blocked)
    });
    let (attempt, read) = result.unwrap();
    let current = read.current();
    let bounded = read.expires_at() <= cutoff;
    let excluded = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .err()
        .map(|error| error.code);
    drop(read);
    f.store.native_consultation_uncertain(attempt).unwrap();
    let saved = status(&f);
    assert!(waited && blocked && current && bounded);
    assert_eq!(excluded.as_deref(), Some("authority-busy"));
    assert_eq!(saved.state, OperationState::Unknown);
    assert_eq!(saved.effects[0].attempt, 1);
    assert_eq!(saved.effects[0].state, EffectState::Unknown);
}

/// A begun consultation lets its read go while it waits for a lock of the
/// media engine, and takes a fresh one for the next ask. The fresh read is
/// for the same attempt only, holds the Writer again, writes nothing, and is
/// refused once the attempt may no longer go on.
#[test]
fn a_begun_consultation_reads_afresh_until_it_is_cancelled_or_settled() {
    let (f, sources, _, origin) = fixture();
    let conversation = || {
        f.store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &f.cid,
                crate::AuthorityMode::Read,
            )
            .unwrap()])
            .map(drop)
            .map_err(|error| error.code)
    };
    let lease = prepare(&f, &sources, &origin);
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    // The first read holds the Writer. A second one beside it is busy, not
    // refused: its caller waits for the release.
    assert_eq!(conversation(), Err("authority-busy".into()));
    assert_eq!(
        f.store
            .try_native_consultation_started_read(&attempt)
            .err()
            .map(|error| error.code)
            .as_deref(),
        Some("authority-busy")
    );
    // Let go, as the waiting consultation does. Nobody waits behind it.
    drop(read);
    assert_eq!(conversation(), Ok(()));
    let begun = status(&f);
    // The next ask: the same attempt, current, under the Writer again, and
    // good for the seal that Core needs.
    let fresh = f
        .store
        .try_native_consultation_started_read(&attempt)
        .unwrap();
    assert!(fresh.current());
    assert!(fresh.expires_at() <= attempt.expires_at());
    assert_eq!(conversation(), Err("authority-busy".into()));
    f.store
        .seal_native_private_consultation(&attempt, &fresh)
        .unwrap();
    drop(fresh);
    assert_eq!(conversation(), Ok(()));
    // Nothing was written: still one attempt, submitted once.
    let after = status(&f);
    assert_eq!(after.state, OperationState::Preparing);
    assert_eq!(after.effects.len(), 1);
    assert_eq!(after.effects[0].attempt, 1);
    assert_eq!(after.effects[0].state, begun.effects[0].state);
    assert_eq!(after.revision, begun.revision);
    // A cancel that came while it waited ends it: no further read.
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-native-consult".into(),
                target_operation_id: "native-consultation".into(),
                reason: None,
            },
        )
        .unwrap();
    assert_eq!(
        f.store
            .try_native_consultation_started_read(&attempt)
            .err()
            .map(|error| error.code)
            .as_deref(),
        Some("forbidden")
    );
    // And so does its settlement.
    f.store
        .record_native_consultation_not_applied(&attempt)
        .unwrap();
    assert!(f
        .store
        .try_native_consultation_started_read(&attempt)
        .is_err());
}

/// A right that is withdrawn while the consultation waits is read by the
/// next ask: the fresh read is refused, and the revocation itself waited for
/// nothing.
#[test]
fn a_right_withdrawn_from_a_waiting_consultation_refuses_its_next_read() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    let admin = f.store.revalidate(&f.admin).unwrap();
    let requester = f.store.revalidate(&f.keys[0]).unwrap();
    let started = std::time::Instant::now();
    f.store.revoke(&admin, &requester.credential_id).unwrap();
    assert!(started.elapsed() < std::time::Duration::from_millis(500));
    assert_eq!(
        f.store
            .try_native_consultation_started_read(&attempt)
            .err()
            .map(|error| error.code)
            .as_deref(),
        Some("unauthorized")
    );
}

/// A cancel of a consultation that has begun stays in its record, because
/// the media engine may have been asked. The Session's owner hears of it
/// once, after the commit, and of nothing else. A cancel before the begin
/// ends the record instead (see `consultation_owner`).
#[test]
fn a_cancel_of_a_begun_consultation_is_told_to_the_owner_and_keeps_the_record_open() {
    use super::consultation_owner::{Live, Told};
    let (f, sources, _, origin) = fixture();
    let live = Live::install(&f);
    let lease = prepare(&f, &sources, &origin);
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    assert_eq!(live.told(), []);
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-native-consult".into(),
                target_operation_id: "native-consultation".into(),
                reason: None,
            },
        )
        .unwrap();
    assert_eq!(
        live.told(),
        [Told::CancelAsked(origin.record_id().to_owned())]
    );
    let after = status(&f);
    assert_eq!(after.state, OperationState::Preparing);
    assert!(after.cancel_requested);
    // The proof that nothing changed ends it as cancelled, told as its end.
    f.store
        .record_native_consultation_not_applied(&attempt)
        .unwrap();
    assert_eq!(status(&f).state, OperationState::Cancelled);
    assert_eq!(
        live.told(),
        [Told::Ended(origin.record_id().to_owned(), true)]
    );
}

/// The fresh read only tries the database as well. A statement of somebody
/// else answers busy at once, the Writer is let go, and the next ask works.
#[test]
fn a_busy_database_refuses_the_fresh_read_at_once_and_keeps_no_writer() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    let other = f.store.connection().unwrap();
    let asked = std::time::Instant::now();
    assert_eq!(
        f.store
            .try_native_consultation_started_read(&attempt)
            .err()
            .map(|error| error.code)
            .as_deref(),
        Some("authority-busy")
    );
    assert!(asked.elapsed() < std::time::Duration::from_millis(500));
    drop(other);
    f.store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .map(drop)
        .unwrap();
    assert!(f
        .store
        .try_native_consultation_started_read(&attempt)
        .unwrap()
        .current());
}

/// A receiver whose connection moved on while the consultation waited is no
/// longer the one of the plan: the next ask gets no read.
#[test]
fn a_receiver_that_changed_during_the_wait_refuses_the_next_read() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    f.retire_offer(&sources[2]);
    let refused = f.store.try_native_consultation_started_read(&attempt);
    let code = refused.err().map(|error| error.code);
    assert!(
        matches!(
            code.as_deref(),
            Some("forbidden" | "conflict" | "not-found")
        ),
        "{code:?}"
    );
}

#[test]
fn consultation_begin_cannot_renew_expired_original_reader_or_start_an_effect() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let mut read = f.store.native_consultation_attempt_read(&lease).unwrap();
    read.limit(crate::now()).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert!(f.store.begin_native_consultation(lease, read).is_err());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(status(&f).effects[0].attempt, 0);
}

/// Once a consultation that may have been sent reads "unknown", asking for
/// the same consultation again gives nothing to send with: no second attempt.
#[test]
fn repeating_a_consultation_that_reads_unknown_sends_nothing_again() {
    let (f, sources, command, origin) = fixture_with_deadline(Some(5));
    let attempt = begin(&f, prepare(&f, &sources, &origin));
    let pending = status(&f);
    let deadline = std::time::UNIX_EPOCH
        + std::time::Duration::from_secs(pending.expires_at.unwrap().try_into().unwrap());
    if let Ok(remaining) = deadline.duration_since(std::time::SystemTime::now()) {
        std::thread::sleep(remaining);
    }
    drop(attempt);
    let get = || OperationAction::Get {
        operation_id: command.operation_id.clone(),
    };
    let mut read = f.enrolled_request(0, "consult-0");
    read.command = crate::PeerCommand::Operation(crate::PeerOperationClaim {
        action: get(),
        conversation_id: Some(command.conversation_id.clone()),
        session_id: Some(command.session_id.clone()),
        connection_id: command.connection_id.clone(),
    });
    let proof = f
        .store
        .admit_peer_authority(
            &read,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    let recovered = f
        .store
        .execute_operation_action_with_peer(&read.credentials[0], get(), &proof)
        .unwrap();
    drop(proof);
    assert_eq!(recovered.state, OperationState::Unknown);
    assert_eq!(recovered.effects.len(), 1);
    assert_eq!(recovered.effects[0].attempt, 1);
    assert_eq!(recovered.effects[0].state, EffectState::Unknown);
    // The original command again, with the sources it was signed for.
    let again = match f.store.try_native_consultation_read(
        &origin,
        &sources[1],
        &[sources[0].clone(), sources[2].clone()],
    ) {
        Err(error) => format!("read refused: {}", error.code),
        Ok(read) => match f
            .store
            .prepare_native_consultation(read, plan(&sources, &origin))
        {
            Err(error) => format!("prepare refused: {}", error.code),
            Ok(None) => "nothing to prepare".into(),
            Ok(Some(_)) => "a new lease".into(),
        },
    };
    // Refused at the first step, so there is no lease to begin a second attempt with.
    assert_eq!(again, "read refused: forbidden");
    assert_eq!(status(&f), recovered);
    // The same command once more, signed now and with a deadline in the future,
    // so that nothing above can be blamed on the passed deadline.
    let admitted = match f.store.admit_transition(
        &f.keys[0],
        command.clone().with_expiry(crate::now() + 60),
    ) {
        Err(error) => format!("refused: {}", error.code),
        Ok(record) => format!("{:?} attempt {}", record.state, record.effects[0].attempt),
    };
    let fresh = match f.store.native_consultation_origin(&f.keys[0], command.clone()) {
        Err(error) => format!("origin refused: {}", error.code),
        Ok(origin) => match f.store.try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()],
        ) {
            Err(error) => format!("read refused: {}", error.code),
            Ok(read) => match f
                .store
                .prepare_native_consultation(read, plan(&sources, &origin))
            {
                Err(error) => format!("prepare refused: {}", error.code),
                Ok(None) => "nothing to prepare".into(),
                Ok(Some(_)) => "a new lease".into(),
            },
        },
    };
    // The operation id is taken: the command with a new deadline is another command
    // under the same id, and the id gives no new origin to read sources with.
    assert_eq!(admitted, "refused: conflict");
    assert_eq!(fresh, "origin refused: forbidden");
    assert_eq!(status(&f), recovered);
}
