//! Controlled return admission; these rows are not native restore evidence.
use super::*;
mod return_begin_admission;
use crate::NativeMediaOrigin;
use connect_protocol::transitions::{
    OperationAction, OperationState, TransitionCommand, TransitionIntent,
};
use std::sync::Arc;

#[test]
fn mounted_native_roster_excludes_retired_and_foreign_ports_without_sql() {
    use crate::transitions::native_command::installed_roster;
    use std::collections::BTreeSet;
    thread_local! { static SQL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
    let f = Fixture::new();
    let first = consultation_reads::ready(&f, 0);
    let second = consultation_reads::ready(&f, 1);
    let check = |expected: BTreeSet<String>| {
        let mut c = f.store.connection().unwrap();
        let runtime = f.store.runtime_epoch();
        let session = first.session_id();
        let reference = c
            .prepare(crate::runtime_sql_indexes::INSTALLED_CONNECTIONS)
            .unwrap()
            .query_map([session, runtime], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<BTreeSet<_>>>()
            .unwrap();
        assert_eq!(reference, expected);
        SQL.set(0);
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        assert_eq!(
            installed_roster(&c, session, runtime).unwrap(),
            Some(expected)
        );
        assert_eq!(
            installed_roster(&c, "another-session", runtime).unwrap(),
            Some(BTreeSet::new())
        );
        assert_eq!(
            installed_roster(&c, session, "another-runtime").unwrap(),
            Some(BTreeSet::new())
        );
        c.trace(None);
        assert_eq!(SQL.get(), 0, "signed roster lookup queried SQL");
    };
    check(BTreeSet::from([
        first.connection_id().to_owned(),
        second.connection_id().to_owned(),
    ]));
    f.retire_offer(&first);
    check(BTreeSet::from([second.connection_id().to_owned()]));
}

pub(super) fn fixture() -> (Fixture, TransitionCommand, String, String) {
    let (f, command, key, parent, _) = fixture_full();
    (f, command, key, parent)
}
pub(super) type ReturnFixture = (
    Fixture,
    TransitionCommand,
    String,
    String,
    Vec<Arc<NativeMediaOrigin>>,
);

pub(super) fn fixture_full() -> ReturnFixture {
    completed(consultation_audiences::established_fixture())
}

pub(super) fn completed(fixture: consultation_audiences::EstablishedFixture) -> ReturnFixture {
    let (f, .., receipt) = &fixture;
    f.store.record_native_consultation_decoded(receipt).unwrap();
    f.store.complete_native_consultation(receipt).unwrap();
    returning(fixture, 4)
}

/// The return of an applied consultation, whatever its own outcome is.
pub(super) fn returning(
    fixture: consultation_audiences::EstablishedFixture,
    expected_revision: u64,
) -> ReturnFixture {
    returning_beside(fixture, expected_revision).0
}

/// The same, with the consultation's own receipt still in hand.
fn returning_beside(
    (f, mut sources, candidate, origin, execution, receipt): consultation_audiences::EstablishedFixture,
    expected_revision: u64,
) -> (ReturnFixture, crate::NativeConsultationApplied) {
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
            "SELECT selection_json FROM issued_native_consultations WHERE operation_record_id=?1",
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
        expected_revision,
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
    let asked = (f, command, key, origin.record_id().into(), sources);
    (asked, receipt)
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
    // The installed control owns the attempt. A standalone cleanup
    // worker cannot claim it, create an effect or release the private pair.
    assert_eq!(
        f.store
            .claim_transition_cleanup(&f.admin, &command.operation_id, 60)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(
        f.store
            .admit_transition_command(&key, command.clone())
            .unwrap(),
        accepted
    );
    let c = f.store.connection().unwrap();
    let issued = crate::transitions::private_execution::issued_return(&c, &accepted.record_id)
        .unwrap()
        .unwrap();
    assert_eq!(issued.target.source, parent);
    let floor = crate::transitions::private_execution::floor::content(
        &c,
        command.connection_id.as_deref().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert!(!floor.candidate);
    assert_eq!(floor.record, parent);
    assert_eq!(floor.partner, issued.candidate);
    assert_eq!(floor.audience, issued.target.audience);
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
/// The completion of the switch moves the Session on. A return that was let in
/// before it could never be completed itself.
#[test]
fn a_return_before_the_completion_of_the_recorded_switch_is_asked_again() {
    let ((f, mut command, key, parent, _), receipt) =
        returning_beside(consultation_audiences::established_fixture(), 3);
    let refused = f.store.admit_transition_command(&key, command.clone());
    assert_eq!(refused.unwrap_err().code, "not-ready");
    f.store.complete_native_consultation(&receipt).unwrap();
    // Nobody has to be heard first. Nothing was kept under the refused name,
    // so the same operation is asked again.
    let refused = f.store.admit_transition_command(&key, command.clone());
    assert!(refused.is_err(), "the revision before the completion");
    command.expected_revision = 4;
    let admitted = f.store.admit_transition_command(&key, command).unwrap();
    assert_eq!(admitted.state, OperationState::Accepted);
    assert_ne!(admitted.record_id, parent);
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
    f.retire_connection(remote);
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
        if observed {
            f.retire_connection(&primary);
        } else {
            // The signed retirement is the only record of a departure. While
            // it cannot be written, the connection is still the live primary.
            f.fail_native_facts();
            assert!(f.try_retire_connection(&primary).is_err());
            f.restore_native_facts();
        }
        let receipt = f.store.admit_transition_command(&key, command).unwrap();
        assert_eq!(receipt.state, OperationState::Accepted);
        assert!(receipt.effects.is_empty() && receipt.result.is_none());
        let state: String = f
            .store
            .connection()
            .unwrap()
            .query_row(
                "SELECT state FROM current_native_connections WHERE id=?1",
                [&primary],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(state, if observed { "retired" } else { "ready" });
    }
}

pub(super) fn return_plan(
    f: &Fixture,
    origin: &crate::NativeConsultationReturnOrigin,
    sources: &[Arc<NativeMediaOrigin>],
) -> Value {
    let c = f.store.connection().unwrap();
    let context: Value = c
        .query_row(
            "SELECT context_selection_json FROM issued_native_returns WHERE operation_record_id=?1",
            [origin.record_id()],
            |r| r.get::<_, String>(0),
        )
        .map(|s| serde_json::from_str(&s).unwrap())
        .unwrap();
    let revisions=sources.iter().map(|s|{
        let revision:u64=c.query_row("SELECT connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision')) FROM current_native_connections WHERE id=?1",[s.connection_id()],|r|r.get(0)).unwrap();
        (s.runtime_connection_id().to_owned(),json!(revision))
    }).collect::<serde_json::Map<_,_>>();
    json!({"operation_id":origin.record_id(),"consultation_record_id":origin.consultation_record_id(),"restore":true,"known_departed_connections":[],"audience_revision":1,"private_connections":context["private"].as_array().unwrap().iter().map(|s|s["runtime_connection_id"].clone()).collect::<Vec<_>>(),"activate_muted":null,"receivers":{},"expected_receiver_revisions":revisions})
}
pub(super) fn prepared(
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
    // A signed return and its original consultation are different subjects.
    // Neither a crossed id nor a spent attempt may be looked up via SQL.
    let check_binding = || {
        use crate::transitions::private_execution::issued_return;
        thread_local! { static SQL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
        let mut c = f.store.connection().unwrap();
        SQL.set(0);
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        let issued = issued_return(&c, origin.record_id()).unwrap().unwrap();
        assert!(matches!(issued_return(&c, &parent), Err(e) if e.code == "forbidden"));
        c.trace(None);
        assert_eq!(SQL.get(), 0, "signed return lookup queried SQL");
        assert_eq!(issued.target.source, parent);
        assert_eq!(issued.candidate, sources[3].connection_id());
    };
    check_binding();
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
    check_binding();
    assert_eq!(
        f.store
            .record_native_consultation_return_applied(&receipt)
            .unwrap(),
        recorded
    );
    let c = f.store.connection().unwrap();
    {
        use crate::transitions::private_execution::{floor, links};
        let lifetime = links::applied_lifetime(&c, &parent, true).unwrap().unwrap();
        assert!(lifetime.restored);
        assert_eq!(lifetime.primary, sources[0].connection_id());
        assert_eq!(lifetime.candidate, sources[3].connection_id());
        assert!(floor::restrictions(&c, &lifetime.primary)
            .unwrap()
            .is_empty());
        let restrictions = floor::restrictions(&c, &lifetime.candidate).unwrap();
        assert_eq!(restrictions.len(), 1);
        let candidate = &restrictions[0];
        assert!(candidate.candidate);
        assert_eq!(candidate.record, parent);
        assert_eq!(candidate.partner, lifetime.primary);
        assert_eq!(candidate.audience, lifetime.audience);
    }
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
    f.retire_offer(&sources[3]);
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
    // Nobody can tell whether the agent is back with the customer. The
    // consultant must not go on hearing the agent on the old switch.
    let pair = || {
        use crate::connection_control::private_consultation::active;
        let c = f.store.connection().unwrap();
        active::current_switched(&f.store, &c, &parent).map(|pair| pair.is_some())
    };
    assert!(pair().unwrap());
    f.store
        .native_consultation_return_uncertain(&attempt)
        .unwrap();
    assert_eq!(pair().unwrap_err().code, "forbidden");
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

/// A Session lease does not have a native preparation or an N+1 retirement
/// record. Its signed admission must still fence the departed endpoint.
#[tokio::test]
async fn native_return_session_lease_departure_preserves_only_the_original_verified_endpoint() {
    for held in [1, 0] {
        let mut f = Fixture::with_identity_kinds(
            vec!["audio".into(), "video".into()],
            [IdentityKind::Ai, IdentityKind::Human, IdentityKind::System],
        );
        for index in 0..3 {
            let actor = f.store.revalidate(&f.keys[index]).unwrap();
            let mut scope = Scope::collaboration(vec!["*".into()]);
            scope.operations.push("stream.subscribe".into());
            if index == 0 {
                scope
                    .operations
                    .extend(["session.consult".into(), "operation.cancel".into()]);
            }
            f.keys[index] = f
                .store
                .issue(&actor.identity_id, scope, crate::now() + 600)
                .unwrap()
                .id;
        }
        let mut request = f.native_request_for(held, 600, "held-port");
        let crate::PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
            unreachable!()
        };
        offer.expected_revision = None;
        let lease = f
            .store
            .register_offer_for_test(&f.keys[held], &request, true)
            .await;
        let sources = (0..3)
            .map(|i| {
                if i == held {
                    lease.origin().clone()
                } else {
                    consultation_reads::ready(&f, i)
                }
            })
            .collect::<Vec<_>>();
        let consult = TransitionCommand {
            operation_id: "held-consultation".into(),
            conversation_id: f.cid.clone(),
            session_id: "session".into(),
            connection_id: Some(sources[0].connection_id().into()),
            expected_revision: f.runtime_session().session.topology_revision,
            intent: TransitionIntent::Consult {
                retained_connid: sources[1].connection_id().into(),
                private_participants: vec![f.pids[0].clone(), f.pids[2].clone()],
                hold_treatment: connect_protocol::transitions::HoldTreatment::Silence,
            },
            payload_extensions: Default::default(),
        };
        let actor = f.store.revalidate(&f.keys[0]).unwrap();
        let execution = f
            .store
            .issue(&actor.identity_id, actor.scope.clone(), crate::now() + 600)
            .unwrap()
            .id;
        f.store
            .admit_transition_command(&execution, consult.clone())
            .unwrap();
        let parent = f
            .store
            .native_consultation_origin(&execution, consult)
            .unwrap();
        let candidate = consultation_audiences::candidate(&f, &parent);
        let (receipt, ()) = consultation_audiences::establish(
            &f,
            &sources,
            &candidate,
            &parent,
            |_, _, _, _, _| (),
        );
        let (f, command, key, _, mut sources) =
            completed((f, sources, candidate, parent, execution, receipt));
        let admitted = f
            .store
            .admit_transition_command(&key, command.clone())
            .unwrap();
        assert!(admitted.effects.is_empty());
        let departed = sources.remove(held);
        lease.retire();
        let origin = f
            .store
            .native_consultation_return_origin(&key, command.clone())
            .unwrap();
        {
            let read = f
                .store
                .try_native_return_read(&origin, &sources, &[])
                .unwrap();
            assert!(read.current());
            assert!(read.media(departed.connection_id(), None).is_none());
            let mut plan = return_plan(&f, &origin, &sources);
            plan["known_departed_connections"] = json!([departed.runtime_connection_id()]);
            thread_local! { static SQL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
            let mut c = f.store.connection().unwrap();
            SQL.set(0);
            c.trace(Some(|_| SQL.set(SQL.get() + 1)));
            read.selection().validate_plan(&f.store, &c, &plan).unwrap();
            plan["known_departed_connections"] = json!([]);
            assert!(read.selection().validate_plan(&f.store, &c, &plan).is_err());
            c.trace(None);
            assert_eq!(SQL.get(), 0, "departed Session port lookup queried SQL");
        }
        let effects = f.count("operation_effects");
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::RevokeEndpoint {
                    operation_id: "withdraw-retired-port".into(),
                    endpoint_id: f.endpoints[held].clone(),
                    expected_revision: 1,
                },
            )
            .unwrap();
        assert!(f
            .store
            .native_consultation_return_origin(&key, command)
            .is_err());
        assert_eq!(f.count("operation_effects"), effects);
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
    f.retire_offer(&remote);
    let origin = f
        .store
        .native_consultation_return_origin(&key, command)
        .unwrap();
    {
        use crate::transitions::native_command::{captured_port, CapturedPort};
        thread_local! { static SQL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
        let mut c = f.store.connection().unwrap();
        let runtime = f.store.runtime_epoch();
        let request = origin.request();
        let describe = |leg: &NativeMediaOrigin| {
            json!({
                "connection_id": leg.connection_id(),
                "runtime_connection_id": leg.runtime_connection_id(),
                "participant_id": leg.participant_id(),
                "membership_epoch": leg.membership_epoch(),
                "generation": leg.generation(),
            })
        };
        let mut retired = describe(&remote);
        let live = describe(&sources[0]);
        SQL.set(0);
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        for leg in [&remote, &sources[0]] {
            assert!(!crate::peer_authority::held_port_ended(
                &c,
                &request.session_id,
                leg.connection_id(),
                leg.runtime_connection_id(),
            )
            .unwrap());
        }
        assert!(matches!(
            captured_port(&c, request, runtime, &retired),
            Ok(Some(CapturedPort::Retired))
        ));
        assert!(matches!(
            captured_port(&c, request, runtime, &live),
            Ok(Some(CapturedPort::Live))
        ));
        assert!(captured_port(&c, request, "other-runtime", &retired).is_err());
        retired["generation"] = json!(remote.generation() + 1);
        assert!(captured_port(&c, request, runtime, &retired).is_err());
        retired["generation"] = json!(remote.generation());
        retired["runtime_connection_id"] = live["runtime_connection_id"].clone();
        assert!(captured_port(&c, request, runtime, &retired).is_err());
        c.trace(None);
        assert_eq!(SQL.get(), 0, "captured native port lookup queried SQL");
    }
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
    f.retire_offer(candidate);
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
    let lifetime =
        crate::transitions::private_execution::links::applied_lifetime(&c, &parent, true)
            .unwrap()
            .unwrap();
    assert!(lifetime.restored);
    assert!(
        crate::transitions::private_execution::floor::restrictions(&c, &lifetime.primary)
            .unwrap()
            .is_empty()
    );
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
        let next = f.restart();
        let successor = &next.store;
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
        let observed: bool = c.query_row("SELECT applied_json IS NOT NULL FROM issued_native_returns WHERE consultation_record_id=?1", [&parent], |r|r.get(0)).unwrap();
        assert!(!observed);
        let live: u64 = c
            .query_row(
                "SELECT COUNT(*) FROM current_native_lifetimes WHERE runtime_epoch=?1 AND retired=0",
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
        "SELECT n.started,e.attempt,e.state FROM issued_native_returns n JOIN issued_consultation_effects e ON e.id=n.effect_id WHERE n.operation_record_id=?1",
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
        "SELECT o.state,e.attempt,e.state FROM issued_native_returns n JOIN private_execution_operations o ON o.record_id=n.operation_record_id JOIN issued_consultation_effects e ON e.id=n.effect_id WHERE n.operation_record_id=?1",
        [origin.record_id()], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    assert_eq!(state, ("unknown".into(), 1, "unknown".into()));
}

#[test]
fn native_return_get_recovers_only_under_fresh_writer_and_keeps_current_and_terminal_get_read_only()
{
    use crate::runtime_membership::topology::attempts::control;
    use connect_protocol::transitions::EffectState;

    let (f, command, key, _, sources) = fixture_full();
    let clock = crate::test_clock::Clock::at(crate::now());
    let (lease, _) = prepared(&f, command.clone(), &key, &sources);
    let owner = f.store.revalidate(&key).unwrap();
    assert!(owner.expires_at > lease.expires_at());
    let scopes = [
        crate::AuthorityScope::identity(&owner.identity_id, crate::AuthorityMode::Read).unwrap(),
        crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap(),
    ];
    let get = OperationAction::Get {
        operation_id: command.operation_id.clone(),
    };
    let snapshot = || {
        let row = control::row(&f.store.connection().unwrap(), lease.record_id(), true)
            .unwrap()
            .unwrap();
        (
            row.record,
            row.lease_until,
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal"),
            f.count("durable_journal_facts"),
        )
    };
    let read = f.store.try_acquire_authority(&scopes).unwrap();
    let before = snapshot();
    assert_eq!(before.1, Some(lease.expires_at()));
    let current = f
        .store
        .execute_operation_action_with_authority(&key, get.clone(), &read)
        .unwrap();
    assert_eq!(current.state, OperationState::Preparing);
    assert_eq!(current.effects.len(), 1);
    assert_eq!(current.effects[0].state, EffectState::Prepared);
    assert_eq!(snapshot(), before);

    // Cross the signed lease boundary while retaining the original reader.
    // Only a new admission may acquire the writer for the recovery fact.
    clock.set(lease.expires_at());
    let refused = f
        .store
        .execute_operation_action_with_authority(&key, get.clone(), &read)
        .unwrap_err();
    assert_eq!(refused.code, "authority-busy");
    assert_eq!(snapshot(), before);
    drop(read);
    let recovered = f.store.execute_operation_action(&key, get.clone()).unwrap();
    assert_eq!(recovered.record_id, lease.record_id());
    assert_eq!(recovered.state, OperationState::Failed);
    assert_eq!(recovered.effects.len(), 1);
    assert_eq!(recovered.effects[0].id, current.effects[0].id);
    assert_eq!(recovered.effects[0].attempt, current.effects[0].attempt);
    assert_eq!(recovered.effects[0].state, EffectState::Cancelled);
    let read = f.store.try_acquire_authority(&scopes).unwrap();
    let after = snapshot();
    assert_eq!(after.0.state, OperationState::Failed);
    assert_eq!(after.5, before.5 + 1);
    assert_eq!(
        f.store
            .execute_operation_action_with_authority(&key, get, &read)
            .unwrap(),
        recovered
    );
    assert_eq!(snapshot(), after);
}

#[test]
fn native_return_capture_drains_current_reader_without_holding_sql_or_reissuing() {
    let (f, command, key, _, sources) = fixture_full();
    let (lease, _) = prepared(&f, command, &key, &sources);
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, cut) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(cut);
    let observed = observation(&attempt.plan().unwrap());
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    let store = &f.store;
    let reader = store.try_acquire_authority(&[scope.clone()]).unwrap();
    let (entered, waiting) = std::sync::mpsc::channel();
    let saved = std::thread::scope(|threads| {
        let original = &receipt;
        let writer = threads.spawn(move || {
            crate::authority_fences::with_waited_lock_probe(
                move || entered.send(()).unwrap(),
                || store.record_native_consultation_return_applied(original),
            )
        });
        waiting
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("historical writer reserved the admission gate");
        drop(
            store
                .try_connection()
                .expect("SQL free while old reader drains"),
        );
        assert!(
            matches!(store.try_acquire_authority(&[scope]), Err(e) if e.code == "authority-busy")
        );
        drop(reader);
        writer.join().unwrap().unwrap()
    });
    assert_eq!(saved.effects.len(), 1);
    assert_eq!(saved.effects[0].attempt, 1);
    assert_eq!(
        saved.effects[0].state,
        connect_protocol::transitions::EffectState::Confirmed
    );
    let snapshot = Store::inspect_snapshot(store.path()).unwrap();
    assert_eq!(
        store
            .record_native_consultation_return_applied(&receipt)
            .unwrap(),
        saved
    );
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), snapshot);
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

/// A return names a consultation. The Store reads from its own record where
/// that consultation stands, refuses a mismatch before anything is saved, and
/// opens again in each of these states.
#[test]
fn the_record_says_where_a_consultation_stands_and_every_state_opens_again() {
    use crate::transitions::private_execution::standing::{recorded, Floor};
    let standing = |f: &Fixture, id: &str| recorded(&f.store.connection().unwrap(), id).unwrap();

    // Before its audience is applied.
    let (f, _, _, origin, _) =
        consultation_audiences::unprepared_fixture(IdentityKind::Human, false);
    assert_eq!(standing(&f, origin.record_id()), Some(Floor::Reserving));
    f.restart();
    let ((f, _, _, origin, _, _), started) = consultation_audiences::capture_started_fixture(
        IdentityKind::Human,
        |f, _, _, attempt, _| standing(f, attempt.record_id()),
    );
    assert_eq!(started, Some(Floor::Publishing));
    assert_eq!(standing(&f, origin.record_id()), Some(Floor::Private));
    f.restart();

    for (stage, stands) in [
        ("none", Floor::Private),
        ("admitted", Floor::Private),
        ("prepared", Floor::Private),
        ("started", Floor::Restoring),
        ("uncertain", Floor::Restoring),
        ("applied", Floor::Public),
    ] {
        let (f, command, key, parent, sources) = fixture_full();
        if stage == "admitted" {
            f.store
                .admit_transition_command(&key, command.clone())
                .unwrap();
        } else if stage != "none" {
            let (lease, _) = prepared(&f, command.clone(), &key, &sources);
            if stage != "prepared" {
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
                if stage == "uncertain" {
                    f.store
                        .native_consultation_return_uncertain(&attempt)
                        .unwrap();
                } else if stage == "applied" {
                    let seen = observation(&plan);
                    let media =
                        crate::native_stream_projection::unchanged_audience_metadata_for_test(
                            &seen,
                        );
                    let receipt = attempt.applied(seen, media).unwrap();
                    f.store
                        .record_native_consultation_return_applied(&receipt)
                        .unwrap();
                }
            }
        }
        assert_eq!(standing(&f, &parent), Some(stands), "{stage}");
        if stands != Floor::Private {
            let mut second = command;
            second.operation_id = "a-second-return".into();
            let before = Store::inspect_snapshot(f.store.path()).unwrap();
            assert!(
                f.store.admit_transition_command(&key, second).is_err(),
                "{stage}"
            );
            assert_eq!(
                Store::inspect_snapshot(f.store.path()).unwrap(),
                before,
                "{stage}: the refusal saved something"
            );
        }
        let next = f.restart();
        assert!(next.store.connection().is_ok(), "{stage}");
    }
}

/// That a consultation was already returned is its state. A party of the
/// talk is told so; another member who holds its record ID and may return
/// consultations is refused like any stranger.
#[test]
fn a_finished_return_is_told_only_to_a_party_of_the_talk() {
    let (f, command, key, _, sources) = fixture_full();
    let (lease, _) = prepared(&f, command.clone(), &key, &sources);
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
    let receipt = attempt
        .applied(
            (observation(&plan)).clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(
                &(observation(&plan)),
            ),
        )
        .unwrap();
    f.store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    let mut again = command.clone();
    again.operation_id = "return-again".into();
    assert_eq!(
        f.store
            .admit_transition_command(&key, again.clone())
            .unwrap_err()
            .code,
        "conflict"
    );
    let own = f.store.revalidate(&key).unwrap().identity_id;
    let mut others = 0;
    for other in &f.keys {
        let identity = f.store.revalidate(other).unwrap().identity_id;
        if identity == own {
            continue;
        }
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("session.consult.return".into());
        let outsider = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
        again.operation_id = format!("return-by-another-{others}");
        assert_eq!(
            f.store
                .admit_transition_command(&outsider, again.clone())
                .unwrap_err()
                .code,
            "forbidden",
            "{identity}"
        );
        others += 1;
    }
    assert!(others >= 2, "{others}");
}
