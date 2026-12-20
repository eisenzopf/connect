//! Controlled return admission; these rows are not native restore evidence.
use super::*;
mod return_begin_admission;
use crate::NativeMediaOrigin;
use connect_protocol::transitions::{
    OperationAction, OperationState, TransitionCommand, TransitionIntent,
};
use std::sync::Arc;

fn fixture() -> (Fixture, TransitionCommand, String, String) {
    let (f, command, key, parent, _) = fixture_full();
    (f, command, key, parent)
}
fn fixture_full() -> (
    Fixture,
    TransitionCommand,
    String,
    String,
    Vec<Arc<NativeMediaOrigin>>,
) {
    let (f, mut sources, candidate, origin, execution, receipt) =
        consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.consult.return".into(), "operation.cancel".into()]);
    let key = f
        .store
        .issue(&actor.identity_id, scope, crate::now() + 600)
        .unwrap()
        .id;
    let operator = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&operator, &execution).unwrap();
    let selection: Value = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT selection_json FROM native_consultation_attempts WHERE operation_record_id=?1",
            [origin.record_id()],
            |r| r.get::<_, String>(0),
        )
        .map(|s| serde_json::from_str(&s).unwrap())
        .unwrap();
    let command = TransitionCommand {
        operation_id: "return-to-public".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: selection["private"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["participant_id"] == f.pids[0])
            .unwrap()["connection_id"]
            .as_str()
            .map(str::to_owned),
        expected_revision: 4,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: origin.record_id().into(),
            retained_connid: selection["remote"]["connection_id"]
                .as_str()
                .unwrap()
                .into(),
        },
        payload_extensions: Default::default(),
    };
    sources.push(candidate);
    (f, command, key, origin.record_id().into(), sources)
}
#[test]
fn native_return_new_current_permission_and_exact_original_context_precede_zero_io_intention() {
    let (f, mut command, key, parent) = fixture();
    command
        .payload_extensions
        .insert("future".into(), json!({"ordered":["b","a"],"null":null}));
    assert!(!f.store.revalidate(&key).unwrap().permits("session.consult"));
    assert!(f
        .store
        .admit_transition_command(&f.keys[0], command.clone())
        .is_err());
    let before = f.count("operations");
    let accepted = f
        .store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    assert_eq!(accepted.state, OperationState::Accepted);
    assert!(accepted.effects.is_empty());
    assert_eq!(f.count("operations"), before + 1);
    let replay = f
        .store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    assert_eq!(accepted, replay);
    let mut changed = command.clone();
    changed.payload_extensions.clear();
    assert_eq!(
        f.store
            .admit_transition_command(&key, changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert!(f
        .store
        .claim_transition(&f.admin, &command.operation_id, 60)
        .unwrap()
        .is_none());
    assert_eq!(
        f.store
            .claim_transition_cleanup(&f.admin, &command.operation_id, 60)
            .unwrap_err()
            .code,
        "conflict"
    );
    let c = f.store.connection().unwrap();
    assert_eq!(c.query_row("SELECT consultation_record_id FROM native_consultation_returns WHERE operation_record_id=?1",[&accepted.record_id],|r|r.get::<_,String>(0)).unwrap(),parent);
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM native_private_content_floors WHERE is_candidate=0",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
}
#[test]
fn native_return_changed_primary_context_revision_and_original_epoch_refuse_before_reservation() {
    for change in ["context", "primary", "remote", "revision"] {
        let (f, mut command, key, _) = fixture();
        match change {
            "context" => {
                let TransitionIntent::ConsultReturn {
                    consultation_record_id,
                    ..
                } = &mut command.intent
                else {
                    panic!()
                };
                *consultation_record_id = "not-an-applied-context".into();
            }
            "primary" => command.connection_id = Some("missing-primary".into()),
            "remote" => {
                let TransitionIntent::ConsultReturn {
                    retained_connid, ..
                } = &mut command.intent
                else {
                    panic!()
                };
                *retained_connid = command.connection_id.clone().unwrap();
            }
            "revision" => command.expected_revision = 3,
            _ => unreachable!(),
        }
        let count = f.count("operations");
        assert!(f.store.admit_transition_command(&key, command).is_err());
        assert_eq!(f.count("operations"), count);
        assert_eq!(f.count("native_consultation_returns"), 0);
    }
}
#[test]
fn native_return_cancelled_before_submission_keeps_private_floor_and_current_authority_on_replay() {
    let (f, command, key, _) = fixture();
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let cancelled = f
        .store
        .execute_operation_action(
            &key,
            OperationAction::Cancel {
                operation_id: "cancel-return".into(),
                target_operation_id: command.operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    assert_eq!(cancelled.state, OperationState::Completed);
    let status = f
        .store
        .execute_operation_action(
            &key,
            OperationAction::Get {
                operation_id: command.operation_id.clone(),
            },
        )
        .unwrap();
    assert_eq!(status.state, OperationState::Cancelled);
    assert!(status.effects.is_empty());
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM native_private_content_floors WHERE is_candidate=0",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    drop(c);
    let operator = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&operator, &key).unwrap();
    assert!(f.store.admit_transition_command(&key, command).is_err());
}
#[test]
fn native_return_known_original_remote_departure_is_admitted_as_intent_without_claiming_a_live_call(
) {
    let (f, command, key, _) = fixture();
    let remote = command.intent.retained();
    {
        let writer = f.controlled_conversation_writer(0);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
            [remote],
        )
        .unwrap();
        c.execute(
            "UPDATE connections SET state='retired',generation=generation+1 WHERE id=?1",
            [remote],
        )
        .unwrap();
    }
    let accepted = f.store.admit_transition_command(&key, command).unwrap();
    assert_eq!(accepted.state, OperationState::Accepted);
    assert!(accepted.effects.is_empty());
    assert!(accepted.result.is_none());
}

#[test]
fn native_return_primary_departure_requires_original_retirement_observation_before_reservation() {
    for observed in [false, true] {
        let (f, command, key, _) = fixture();
        let primary = command.connection_id.clone().unwrap();
        let writer = f.controlled_conversation_writer(0);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE connections SET state='retired',generation=generation+1 WHERE id=?1",
            [&primary],
        )
        .unwrap();
        if observed {
            c.execute(
                "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
                [&primary],
            )
            .unwrap();
        }
        drop(c);
        drop(writer);
        let before = f.count("operations");
        let result = f.store.admit_transition_command(&key, command);
        if observed {
            let receipt = result.unwrap();
            assert_eq!(receipt.state, OperationState::Accepted);
            assert!(receipt.effects.is_empty() && receipt.result.is_none());
        } else {
            assert_eq!(result.unwrap_err().code, "not-ready");
            assert_eq!(f.count("operations"), before);
        }
    }
}

pub(super) fn return_plan(
    f: &Fixture,
    origin: &crate::NativeConsultationReturnOrigin,
    sources: &[Arc<NativeMediaOrigin>],
) -> Value {
    let c = f.store.connection().unwrap();
    let context:Value=c.query_row("SELECT context_selection_json FROM native_consultation_returns WHERE operation_record_id=?1",[origin.record_id()],|r|r.get::<_,String>(0)).map(|s|serde_json::from_str(&s).unwrap()).unwrap();
    let revisions=sources.iter().map(|s|{
        let revision:u64=c.query_row("SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1",[s.connection_id()],|r|r.get(0)).unwrap();
        (s.runtime_connection_id().to_owned(),json!(revision))
    }).collect::<serde_json::Map<_,_>>();
    json!({"operation_id":origin.record_id(),"consultation_record_id":origin.consultation_record_id(),"restore":true,"known_departed_connections":[],"audience_revision":1,"private_connections":context["private"].as_array().unwrap().iter().map(|s|s["runtime_connection_id"].clone()).collect::<Vec<_>>(),"activate_muted":null,"receivers":{},"expected_receiver_revisions":revisions})
}
fn prepared(
    f: &Fixture,
    command: TransitionCommand,
    key: &str,
    sources: &[Arc<NativeMediaOrigin>],
) -> (
    crate::NativeConsultationReturnLease,
    crate::NativeConsultationReturnOrigin,
) {
    f.store
        .admit_transition_command(key, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_consultation_return_origin(key, command)
        .unwrap();
    let plan = return_plan(f, &origin, sources);
    let read = f
        .store
        .try_native_return_read(&origin, sources, &[])
        .unwrap();
    // Only the purpose-bound restore view can reopen the original public pair.
    assert!(read
        .media(sources[1].connection_id(), Some(sources[0].connection_id()))
        .is_some());
    assert!(read
        .media(sources[1].connection_id(), Some(sources[3].connection_id()))
        .is_none());
    assert!(read
        .media(sources[3].connection_id(), Some(sources[0].connection_id()))
        .is_none());
    let lease = f
        .store
        .prepare_native_consultation_return(read, plan)
        .unwrap()
        .unwrap();
    (lease, origin)
}
pub(super) fn observation(plan: &Value) -> Value {
    let revisions = plan["expected_receiver_revisions"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(id, n)| (id.clone(), json!(n.as_u64().unwrap() + 1)))
        .collect::<serde_json::Map<_, _>>();
    json!({"operation_id":plan["operation_id"],"audience_revision":2,"receiver_revisions":revisions,"restored":true,"departed_connections":[],"participant_handoff":null,"participant_replacement":null})
}
#[test]
fn native_return_reservation_refuses_contended_sql_or_authority_without_effect() {
    let (f, command, key, _, sources) = fixture_full();
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_consultation_return_origin(&key, command)
        .unwrap();
    let plan = return_plan(&f, &origin, &sources);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let effects_before = f.count("operation_effects");
    let input = || {
        f.store
            .try_native_return_read(&origin, &sources, &[])
            .unwrap()
    };

    let writer = rusqlite::Connection::open(f.store.path()).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let read = input();
    let started = std::time::Instant::now();
    let refusal = f
        .store
        .prepare_native_consultation_return(read, plan.clone())
        .unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_millis(500));
    assert_eq!(refusal.code, "authority-busy");
    drop(f.store.try_connection().unwrap());
    writer.execute_batch("ROLLBACK").unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);

    let reader = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    let read = input();
    let started = std::time::Instant::now();
    let refusal = f
        .store
        .prepare_native_consultation_return(read, plan.clone())
        .unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_millis(500));
    assert_eq!(refusal.code, "authority-busy");
    drop(f.store.try_connection().unwrap());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(reader);

    // Failed metadata admission must preserve the actual private audience.
    assert!(f
        .store
        .try_native_media_read(&sources[0], Some(&sources[3]))
        .is_ok());
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_err());
    let lease = f
        .store
        .prepare_native_consultation_return(input(), plan.clone())
        .unwrap()
        .unwrap();
    assert_eq!(lease.plan().unwrap(), plan);
    assert_eq!(f.count("operation_effects"), effects_before + 1);
}
#[test]
fn native_return_single_attempt_and_captured_recording_lifts_only_primary_floor_after_revocation() {
    let (f, command, key, parent, sources) = fixture_full();
    let (lease, origin) = prepared(&f, command.clone(), &key, &sources);
    let plan = lease.plan().unwrap();
    let duplicate = f
        .store
        .prepare_native_consultation_return(
            f.store
                .try_native_return_read(&origin, &sources, &[])
                .unwrap(),
            plan.clone(),
        )
        .unwrap()
        .unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    assert!(f
        .store
        .begin_native_consultation_return(
            duplicate,
            f.store
                .try_native_return_read(&origin, &sources, &[])
                .unwrap()
        )
        .is_err());
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_err());
    let receipt = attempt
        .applied(
            (observation(&plan)).clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(
                &(observation(&plan)),
            ),
        )
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &key).unwrap();
    assert!(f
        .store
        .native_consultation_return_origin(&key, command)
        .is_err());
    let recorded = f
        .store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    assert_eq!(recorded.effects.len(), 1);
    assert_eq!(
        f.store
            .record_native_consultation_return_applied(&receipt)
            .unwrap(),
        recorded
    );
    let c = f.store.connection().unwrap();
    assert_eq!(c.query_row("SELECT COUNT(*) FROM native_private_content_floors WHERE operation_record_id=?1 AND is_candidate=0",[&parent],|r|r.get::<_,u64>(0)).unwrap(),0);
    assert_eq!(c.query_row("SELECT COUNT(*) FROM native_private_content_floors WHERE operation_record_id=?1 AND is_candidate=1",[&parent],|r|r.get::<_,u64>(0)).unwrap(),1);
    assert!(c
        .query_row(
            "SELECT restored_at FROM native_private_lifetimes WHERE operation_record_id=?1",
            [&parent],
            |r| r.get::<_, Option<i64>>(0)
        )
        .unwrap()
        .is_some());
    drop(c);
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_ok());
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[3]))
        .is_err());
    assert!(f
        .store
        .complete_native_consultation_return(&receipt)
        .unwrap()
        .is_none());
    {
        let writer = f.controlled_conversation_writer(0);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
            [sources[3].connection_id()],
        )
        .unwrap();
        c.execute(
            "UPDATE connections SET state='retired',generation=generation+1 WHERE id=?1",
            [sources[3].connection_id()],
        )
        .unwrap();
    }
    let completed = f
        .store
        .complete_native_consultation_return(&receipt)
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, OperationState::Completed);
    assert_eq!(
        completed.result.as_ref().unwrap()["remote_continuing"],
        true
    );
    assert_eq!(
        completed.result.as_ref().unwrap()["retired_connection_ids"],
        json!([sources[3].connection_id()])
    );
    assert_eq!(
        f.store
            .complete_native_consultation_return(&receipt)
            .unwrap()
            .unwrap(),
        completed
    );
}
#[test]
fn native_return_uncertainty_and_cancel_never_lift_private_floor_or_allow_second_attempt() {
    let (f, command, key, parent, sources) = fixture_full();
    let (lease, origin) = prepared(&f, command.clone(), &key, &sources);
    let plan = lease.plan().unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    f.store
        .native_consultation_return_uncertain(&attempt)
        .unwrap();
    let replay = f.store.admit_transition_command(&key, command).unwrap();
    assert_eq!(replay.state, OperationState::Unknown);
    assert!(f
        .store
        .try_native_return_read(&origin, &sources, &[])
        .is_err());
    let _ = plan;
    let c = f.store.connection().unwrap();
    assert_eq!(c.query_row("SELECT COUNT(*) FROM native_private_content_floors WHERE operation_record_id=?1 AND is_candidate=0",[parent],|r|r.get::<_,u64>(0)).unwrap(),1);
}
#[test]
fn native_return_duplicate_private_ports_and_changed_plan_revisions_refuse_before_effect() {
    for malformed in ["duplicate", "revision", "context", "candidate-public"] {
        let (f, command, key, _, sources) = fixture_full();
        f.store
            .admit_transition_command(&key, command.clone())
            .unwrap();
        let origin = f
            .store
            .native_consultation_return_origin(&key, command)
            .unwrap();
        let mut plan = return_plan(&f, &origin, &sources);
        match malformed {
            "duplicate" => {
                let duplicate = plan["private_connections"][0].clone();
                plan["private_connections"]
                    .as_array_mut()
                    .unwrap()
                    .push(duplicate);
            }
            "revision" => {
                plan["expected_receiver_revisions"][sources[0].runtime_connection_id()] =
                    json!(9007199254740991u64)
            }
            "context" => plan["consultation_record_id"] = json!("other-root"),
            "candidate-public" => {
                plan["receivers"] =
                    json!({sources[1].runtime_connection_id():[sources[3].runtime_connection_id()]})
            }
            _ => unreachable!(),
        }
        let count = f.count("operation_effects");
        assert!(f
            .store
            .prepare_native_consultation_return(
                f.store
                    .try_native_return_read(&origin, &sources, &[])
                    .unwrap(),
                plan
            )
            .is_err());
        assert_eq!(f.count("operation_effects"), count);
    }
}

#[test]
fn native_return_original_remote_departure_after_admission_uses_only_surviving_physical_authority()
{
    return_after_source_departure(1);
}
#[test]
fn native_return_original_primary_departure_after_admission_uses_only_surviving_physical_authority()
{
    return_after_source_departure(0);
}
fn return_after_source_departure(index: usize) {
    let (f, command, key, parent, mut sources) = fixture_full();
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let remote = sources.remove(index);
    {
        let writer = f.controlled_conversation_writer(0);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
            [remote.connection_id()],
        )
        .unwrap();
        c.execute(
            "UPDATE connections SET state='retired',generation=generation+1 WHERE id=?1",
            [remote.connection_id()],
        )
        .unwrap();
    }
    let origin = f
        .store
        .native_consultation_return_origin(&key, command)
        .unwrap();
    let mut plan = return_plan(&f, &origin, &sources);
    plan["known_departed_connections"] = json!([remote.runtime_connection_id()]);
    let read = f
        .store
        .try_native_return_read(&origin, &sources, &[])
        .unwrap();
    assert!(read.media(remote.connection_id(), None).is_none());
    let lease = f
        .store
        .prepare_native_consultation_return(read, plan.clone())
        .unwrap()
        .unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    let mut applied = observation(&plan);
    applied["departed_connections"] = plan["known_departed_connections"].clone();
    let receipt = attempt
        .applied(
            (applied).clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&(applied)),
        )
        .unwrap();
    f.store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    let candidate = sources.last().unwrap();
    {
        let writer = f.controlled_conversation_writer(0);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
            [candidate.connection_id()],
        )
        .unwrap();
        c.execute(
            "UPDATE connections SET state='retired',generation=generation+1 WHERE id=?1",
            [candidate.connection_id()],
        )
        .unwrap();
    }
    let completed = f
        .store
        .complete_native_consultation_return(&receipt)
        .unwrap()
        .unwrap();
    let result = completed.result.unwrap();
    assert_eq!(result["remote_continuing"], false);
    assert!(result["retired_connection_ids"]
        .as_array()
        .unwrap()
        .iter()
        .any(|id| id == remote.connection_id()));
    assert!(!result["retained_connection_ids"]
        .as_array()
        .unwrap()
        .iter()
        .any(|id| id == remote.connection_id()));
    let c = f.store.connection().unwrap();
    assert_eq!(c.query_row("SELECT COUNT(*) FROM native_private_content_floors WHERE operation_record_id=?1 AND is_candidate=0",[parent],|r|r.get::<_,u64>(0)).unwrap(),0);
}

#[test]
fn native_return_restart_preserves_private_floor_and_never_reuses_predecessor_restore_custody() {
    use connect_protocol::transitions::EffectState;
    for stage in ["admitted", "prepared", "started", "captured"] {
        let (f, command, key, parent, sources) = fixture_full();
        let (old_lease, receipt) = if stage == "admitted" {
            f.store
                .admit_transition_command(&key, command.clone())
                .unwrap();
            (None, None)
        } else {
            let (lease, _) = prepared(&f, command.clone(), &key, &sources);
            if stage == "prepared" {
                (Some(lease), None)
            } else {
                let plan = lease.plan().unwrap();
                let read = f
                    .store
                    .native_consultation_return_attempt_read(&lease)
                    .unwrap();
                let (attempt, read) = f
                    .store
                    .begin_native_consultation_return(lease, read)
                    .unwrap();
                drop(read);
                // Controlled captured metadata, not an actual Core application.
                let receipt = if stage == "captured" {
                    Some(attempt.applied((observation(&plan)).clone(), crate::native_stream_projection::unchanged_audience_metadata_for_test(&(observation(&plan)))).unwrap())
                } else {
                    drop(attempt);
                    None
                };
                (None, receipt)
            }
        };
        let path = f.store.path().to_path_buf();
        let Fixture { _dir, store, .. } = f;
        drop(store);
        let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let state = successor
            .execute_operation_action(
                &key,
                OperationAction::Get {
                    operation_id: command.operation_id.clone(),
                },
            )
            .unwrap();
        let possible = matches!(stage, "started" | "captured");
        assert_eq!(
            state.state,
            if possible {
                OperationState::Unknown
            } else {
                OperationState::Failed
            },
            "{stage}"
        );
        assert_eq!(state.effects.len(), usize::from(stage != "admitted"));
        for effect in &state.effects {
            assert_eq!(effect.attempt, u64::from(possible));
            assert_eq!(
                effect.state,
                if possible {
                    EffectState::Unknown
                } else {
                    EffectState::Cancelled
                }
            );
        }
        if let Some(lease) = old_lease {
            assert!(successor
                .native_consultation_return_attempt_read(&lease)
                .is_err());
        }
        if let Some(receipt) = receipt {
            assert!(successor
                .record_native_consultation_return_applied(&receipt)
                .is_err());
        }
        assert!(successor
            .native_consultation_return_origin(&key, command)
            .is_err());
        let c = successor.connection().unwrap();
        let floors: u64 = c
            .query_row(
                "SELECT COUNT(*) FROM native_private_content_floors WHERE operation_record_id=?1",
                [&parent],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(floors, 2, "{stage}: restart cannot invent restoration");
        let observed: bool = c.query_row("SELECT applied_json IS NOT NULL FROM native_consultation_returns WHERE consultation_record_id=?1", [&parent], |r|r.get(0)).unwrap();
        assert!(!observed);
        let live: u64 = c
            .query_row(
                "SELECT COUNT(*) FROM native_connection_lifetimes WHERE runtime_epoch=?1 AND retired=0",
                [successor.runtime_epoch()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            live, 0,
            "predecessor native resources cannot survive restart"
        );
        drop(c);
        for source in &sources {
            assert!(successor.try_native_media_read(source, None).is_err());
        }
        drop(successor);
        drop(_dir);
    }
}

#[test]
fn native_return_cut_consumes_reads_and_preserves_same_unknown_attempt_through_metadata_pressure() {
    let (mut f, command, key, _parent, sources) = fixture_full();
    let (lease, origin) = prepared(&f, command.clone(), &key, &sources);
    let original_until = lease.expires_at();
    let plan = lease.plan().unwrap();
    let alias = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let selected = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .begin_native_consultation_return(lease, selected)
            .err()
            .expect("retained read must defer cut Writer")
            .code,
        "authority-busy"
    );
    assert!(alias.current());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(alias);
    // Recover only the same durable, not-started reservation under fresh current
    // authority, without another logical command, effect, Core call or budget.
    let lease = f
        .store
        .prepare_native_consultation_return(
            f.store
                .try_native_return_read(&origin, &sources, &[])
                .unwrap(),
            plan,
        )
        .unwrap()
        .unwrap();
    assert!(lease.expires_at() <= original_until);
    let selected = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, cut) = f
        .store
        .begin_native_consultation_return(lease, selected)
        .unwrap();
    assert!(cut.current() && cut.expires_at() <= original_until);
    let read_scope =
        crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    assert_eq!(
        f.store
            .try_acquire_authority(&[read_scope.clone()])
            .unwrap_err()
            .code,
        "authority-busy"
    );
    let exact: (bool,u64,String) = f.store.connection().unwrap().query_row(
        "SELECT n.started,e.attempt,e.state FROM native_consultation_returns n JOIN operation_effects e ON e.id=n.effect_id WHERE n.operation_record_id=?1",
        [origin.record_id()], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    assert_eq!(exact, (true, 1, "submitting".into()));
    drop(cut);
    assert!(
        f.store.try_acquire_authority(&[read_scope]).is_ok(),
        "opaque attempt retains no cut Writer"
    );
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &key)
        .unwrap();
    let sql = f.store.connection().unwrap();
    assert_eq!(
        f.store
            .native_consultation_return_uncertain(&attempt)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(sql);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let limit = f.store.limits.journal_events;
    f.store.limits.journal_events = 0;
    let refused = f.store.native_consultation_return_uncertain(&attempt);
    f.store.limits.journal_events = limit;
    assert_eq!(refused.unwrap_err().code, "capacity-exceeded");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    f.store
        .native_consultation_return_uncertain(&attempt)
        .unwrap();
    let recorded = Store::inspect_snapshot(f.store.path()).unwrap();
    f.store
        .native_consultation_return_uncertain(&attempt)
        .unwrap();
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), recorded);
    let state: (String,u64,String) = f.store.connection().unwrap().query_row(
        "SELECT o.state,e.attempt,e.state FROM native_consultation_returns n JOIN operations o ON o.record_id=n.operation_record_id JOIN operation_effects e ON e.id=n.effect_id WHERE n.operation_record_id=?1",
        [origin.record_id()], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    assert_eq!(state, ("unknown".into(), 1, "unknown".into()));
}

#[test]
fn native_return_get_recovers_only_under_fresh_writer_and_keeps_current_and_terminal_get_read_only()
{
    let (f, command, key, _, sources) = fixture_full();
    let (lease, _) = prepared(&f, command.clone(), &key, &sources);
    let owner = f.store.revalidate(&key).unwrap().identity_id;
    let scopes = [
        crate::AuthorityScope::identity(&owner, crate::AuthorityMode::Read).unwrap(),
        crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap(),
    ];
    let get = OperationAction::Get {
        operation_id: command.operation_id.clone(),
    };
    let read = f.store.try_acquire_authority(&scopes).unwrap();
    let current = f
        .store
        .execute_operation_action_with_authority(&key, get.clone(), &read)
        .unwrap();
    assert_eq!(current.state, OperationState::Preparing);
    drop(read);
    f.change_fixture()
        .execute(
            "UPDATE operations SET lease_expires_at=?2 WHERE record_id=?1",
            params![lease.record_id(), crate::now() - 1],
        )
        .unwrap();
    let read = f.store.try_acquire_authority(&scopes).unwrap();
    let before = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    let refused = f
        .store
        .execute_operation_action_with_authority(&key, get.clone(), &read)
        .unwrap_err();
    assert_eq!(refused.code, "authority-busy");
    assert_eq!(
        before,
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
    let state: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT state FROM operations WHERE record_id=?1",
            [lease.record_id()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "preparing");
    drop(read);
    let recovered = f.store.execute_operation_action(&key, get.clone()).unwrap();
    assert_eq!(recovered.record_id, lease.record_id());
    assert_eq!(recovered.state, OperationState::Failed);
    assert_eq!(recovered.effects.len(), 1);
    assert_eq!(recovered.effects[0].id, current.effects[0].id);
    assert_eq!(recovered.effects[0].attempt, current.effects[0].attempt);
    let read = f.store.try_acquire_authority(&scopes).unwrap();
    let after = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    assert_eq!(
        f.store
            .execute_operation_action_with_authority(&key, get, &read)
            .unwrap(),
        recovered
    );
    assert_eq!(
        after,
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
}

#[test]
fn native_return_metadata_keeps_identity_readers_through_reservation_begin_and_capture() {
    let (f, command, key, _, sources) = fixture_full();
    f.store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_consultation_return_origin(&key, command)
        .unwrap();
    let plan = return_plan(&f, &origin, &sources);
    let actor = f.store.revalidate(&key).unwrap().identity_id;
    let reader = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::identity(
            &actor,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    let read = f
        .store
        .try_native_return_read(&origin, &sources, &[])
        .unwrap();
    let lease = f
        .store
        .prepare_native_consultation_return(read, plan.clone())
        .unwrap()
        .unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    // Controlled outcome only; signed Service owns physical restoration proof.
    let observed = observation(&plan);
    let receipt = attempt
        .applied(
            observed.clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed),
        )
        .unwrap();
    f.store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    assert!(
        f.store
            .complete_native_consultation_return(&receipt)
            .unwrap()
            .is_none(),
        "live original candidate still requires actual retirement"
    );
    assert!(
        f.store
            .try_acquire_authority(&[crate::AuthorityScope::identity(
                &actor,
                crate::AuthorityMode::Write
            )
            .unwrap()])
            .is_err(),
        "original unrelated identity reader was never consumed or upgraded"
    );
    drop(reader);
}
