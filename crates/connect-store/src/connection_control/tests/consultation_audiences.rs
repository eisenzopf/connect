//! Controlled durable content fences and captured media progress, no Core IO.
use super::*;
use crate::changed_rows::Changed as _;
use crate::NativeMediaOrigin;
use connect_protocol::transitions::OperationState;
use std::sync::Arc;
mod credential_refresh;
mod session_owner;
pub(super) fn candidate(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
) -> Arc<NativeMediaOrigin> {
    candidate_named(f, origin, "closed-candidate")
}
pub(super) fn candidate_named(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
    name: &str,
) -> Arc<NativeMediaOrigin> {
    candidate_for_actor(f, origin, name, 2)
}

fn candidate_for_actor(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
    name: &str,
    actor: usize,
) -> Arc<NativeMediaOrigin> {
    let signed = candidate_request(f, origin, name, actor);
    f.retained_offer(actor, &signed)
}
pub(super) fn candidate_request(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
    name: &str,
    actor: usize,
) -> crate::PeerAuthorityRequest {
    let mut request = f.request(actor, name);
    request.intent.session_id = origin.request().session_id.clone();
    request.intent.offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()});
    f.store
        .register_native_consultation_leg(origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    crate::PeerAuthorityRequest {
        credentials: vec![f.keys[actor].clone()],
        device: crate::PeerDeviceClaim {
            id: format!("device-{actor}"),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: format!("native-key-{actor}"),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(request.intent),
    }
}
fn audience_plan(
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &NativeMediaOrigin,
    origin: &crate::NativeConsultationOrigin,
) -> Value {
    audience_plan_from(sources, candidate, origin, 1)
}
/// `heard` is the receiver revision at which the two held ports are now.
fn audience_plan_from(
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &NativeMediaOrigin,
    origin: &crate::NativeConsultationOrigin,
    heard: u64,
) -> Value {
    let (p, r, c, outside) = (
        sources[0].runtime_connection_id(),
        sources[1].runtime_connection_id(),
        candidate.runtime_connection_id(),
        sources[2].runtime_connection_id(),
    );
    json!({"operation_id":origin.record_id(),"audience_revision":0,"private_connections":[p,c],"receivers":{p:[c],c:[p],r:[]},"activate_muted":c,"expected_receiver_revisions":{p:heard,r:heard,c:2,outside:1}})
}
pub(super) fn prepare(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &crate::NativeConsultationOrigin,
) -> crate::NativeConsultationLease {
    prepare_plan(
        f,
        sources,
        candidate,
        origin,
        audience_plan(sources, candidate, origin),
    )
}
fn prepare_plan(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &crate::NativeConsultationOrigin,
    plan: Value,
) -> crate::NativeConsultationLease {
    let read = f
        .store
        .try_native_consultation_scene_read(
            origin,
            &crate::ConsultationMediaOrigin::Native(sources[1].clone()),
            &[sources[0].clone(), candidate.clone()]
                .into_iter()
                .map(crate::ConsultationMediaOrigin::Native)
                .collect::<Vec<_>>(),
            &[sources[2].clone()],
            &[],
        )
        .unwrap();
    f.store
        .prepare_native_consultation(read, plan)
        .unwrap()
        .unwrap()
}
#[test]
fn primary_private_content_floor_precedes_submission_and_rejects_broad_or_public_provider_sources()
{
    let (f, sources, _, origin) = consultation_reads::fixture();
    let candidate = candidate(&f, &origin);
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_ok());
    let _lease = prepare(&f, &sources, &candidate, &origin);
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_err());
    assert!(f
        .store
        .try_native_media_read(&sources[2], Some(&sources[0]))
        .is_err());
    assert!(f
        .store
        .try_native_media_read(&candidate, Some(&sources[0]))
        .is_ok());
    let c = f.store.connection().unwrap();
    let private = &[(f.pids[0].clone(), 1), (f.pids[2].clone(), 1)];
    assert!(super::super::private_consultation::observation_allowed(
        &c,
        sources[0].connection_id(),
        private
    )
    .unwrap());
    assert!(!super::super::private_consultation::observation_allowed(
        &c,
        sources[0].connection_id(),
        &[(f.pids[0].clone(), 1), (f.pids[1].clone(), 1)]
    )
    .unwrap());
    assert!(super::super::private_consultation::require_connection_context(&c, "session").is_err());
    let started: bool = c
        .query_row(
            "SELECT started FROM issued_native_consultations WHERE operation_record_id=?1",
            [origin.record_id()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!started);
    drop(c);
    let messages = f.count("messages");
    assert_eq!(
        f.store
            .record_session_transcript(
                "session",
                "private-provider-ref",
                "user",
                "final",
                "private marker"
            )
            .unwrap_err()
            .code,
        "private-context-required"
    );
    assert_eq!(
        f.store
            .prepare_vapi_session_context(&f.keys[0], "session")
            .err()
            .unwrap()
            .code,
        "private-context-required"
    );
    assert_eq!(f.count("messages"), messages);
}
#[test]
fn unsubmitted_cancel_releases_primary_floor_but_uncertain_submission_keeps_it_closed() {
    for started in [false, true] {
        let (f, sources, command, origin) =
            consultation_reads::fixture_with_consultant(IdentityKind::Human, false);
        let candidate = candidate(&f, &origin);
        let lease = prepare(&f, &sources, &candidate, &origin);
        let attempt = if started {
            let read = f.store.native_consultation_attempt_read(&lease).unwrap();
            let (a, r) = f.store.begin_native_consultation(lease, read).unwrap();
            drop(r);
            Some(a)
        } else {
            None
        };
        f.store
            .execute_operation_action(
                &f.keys[0],
                connect_protocol::transitions::OperationAction::Cancel {
                    operation_id: "cancel-fenced".into(),
                    target_operation_id: command.operation_id,
                    reason: None,
                },
            )
            .unwrap();
        let c = f.store.connection().unwrap();
        let partner =
            super::super::private_consultation::private_partner(&c, sources[0].connection_id())
                .unwrap();
        assert_eq!(partner.is_some(), started);
        drop(c);
        drop(attempt);
    }
}

pub(in crate::connection_control::tests) type EstablishedFixture = (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    Arc<NativeMediaOrigin>,
    crate::NativeConsultationOrigin,
    String,
    crate::NativeConsultationApplied,
);
pub(super) fn established_owner_fixture() -> EstablishedFixture {
    capture_started_fixture_in(IdentityKind::Human, true, |_, _, _, _, _| ()).0
}
pub(super) fn established_fixture() -> EstablishedFixture {
    established_fixture_as(IdentityKind::Human)
}
pub(super) fn established_fixture_as(consultant: IdentityKind) -> EstablishedFixture {
    capture_started_fixture(consultant, |_, _, _, _, _| ()).0
}

pub(in crate::connection_control::tests) fn capture_started_fixture<T>(
    consultant: IdentityKind,
    capture: impl FnOnce(
        &Fixture,
        &[Arc<NativeMediaOrigin>],
        &Arc<NativeMediaOrigin>,
        &crate::NativeConsultationAttempt,
        &mut crate::NativeConsultationRead,
    ) -> T,
) -> (EstablishedFixture, T) {
    capture_started_fixture_in(consultant, false, capture)
}
fn capture_started_fixture_in<T>(
    consultant: IdentityKind,
    observe: bool,
    capture: impl FnOnce(
        &Fixture,
        &[Arc<NativeMediaOrigin>],
        &Arc<NativeMediaOrigin>,
        &crate::NativeConsultationAttempt,
        &mut crate::NativeConsultationRead,
    ) -> T,
) -> (EstablishedFixture, T) {
    let (f, sources, candidate, origin, controller) = unprepared_fixture(consultant, observe);
    let (receipt, captured) = establish(&f, &sources, &candidate, &origin, capture);
    (
        (f, sources, candidate, origin, controller, receipt),
        captured,
    )
}
/// The consultation and its candidate, before any native preparation.
pub(super) fn unprepared_fixture(
    consultant: IdentityKind,
    observe: bool,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    Arc<NativeMediaOrigin>,
    crate::NativeConsultationOrigin,
    String,
) {
    let (f, sources, command, _) = consultation_reads::fixture_with_consultant(consultant, observe);
    prepare_private_fixture(f, sources, command)
}
fn prepare_private_fixture(
    f: Fixture,
    sources: Vec<Arc<NativeMediaOrigin>>,
    command: connect_protocol::transitions::TransitionCommand,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    Arc<NativeMediaOrigin>,
    crate::NativeConsultationOrigin,
    String,
) {
    let (origin, controller) = execution_controller(&f, command);
    let candidate = candidate(&f, &origin);
    (f, sources, candidate, origin, controller)
}

pub(super) fn execution_controller(
    f: &Fixture,
    command: connect_protocol::transitions::TransitionCommand,
) -> (crate::NativeConsultationOrigin, String) {
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.consult".into(), "operation.cancel".into()]);
    // This execution credential is independent of the primary's actual native
    // credential. Its later revocation must not revoke another peer's grant.
    let controller = f
        .store
        .issue(&identity, scope, crate::now() + 40)
        .unwrap()
        .id;
    let origin = f
        .store
        .native_consultation_origin(&controller, command)
        .unwrap();
    (origin, controller)
}

/// Prepare, start and record the private audio. An AI consultant's provider
/// context must be confirmed first; the Store refuses any other order.
pub(super) fn establish<T>(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &crate::NativeConsultationOrigin,
    capture: impl FnOnce(
        &Fixture,
        &[Arc<NativeMediaOrigin>],
        &Arc<NativeMediaOrigin>,
        &crate::NativeConsultationAttempt,
        &mut crate::NativeConsultationRead,
    ) -> T,
) -> (crate::NativeConsultationApplied, T) {
    let lease = prepare(f, sources, candidate, origin);
    establish_from(f, sources, candidate, origin, lease, capture)
}
fn establish_from<T>(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &crate::NativeConsultationOrigin,
    lease: crate::NativeConsultationLease,
    capture: impl FnOnce(
        &Fixture,
        &[Arc<NativeMediaOrigin>],
        &Arc<NativeMediaOrigin>,
        &crate::NativeConsultationAttempt,
        &mut crate::NativeConsultationRead,
    ) -> T,
) -> (crate::NativeConsultationApplied, T) {
    let plan = lease.plan().unwrap();
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, mut read) = f.store.begin_native_consultation(lease, read).unwrap();
    let captured = capture(f, sources, candidate, &attempt, &mut read);
    drop(read);
    let revisions = plan["expected_receiver_revisions"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(id, n)| (id.clone(), json!(n.as_u64().unwrap() + 1)))
        .collect::<serde_json::Map<_, _>>();
    let receipt=attempt.applied((json!({"operation_id":origin.record_id(),"audience_revision":1,"receiver_revisions":revisions,"restored":false,"departed_connections":[],"participant_handoff":null,"participant_replacement":null})).clone(), crate::native_stream_projection::unchanged_audience_metadata_for_test(&(json!({"operation_id":origin.record_id(),"audience_revision":1,"receiver_revisions":revisions,"restored":false,"departed_connections":[],"participant_handoff":null,"participant_replacement":null})))).unwrap();
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    (receipt, captured)
}

/// A private audience is people and assistants. Anybody else is refused before
/// Core is asked, and the caller stays with the agent.
#[test]
fn an_external_or_a_system_consultant_is_refused_before_the_switch() {
    for kind in [IdentityKind::External, IdentityKind::System] {
        let (f, sources, candidate, origin, _) = unprepared_fixture(kind.clone(), false);
        let heard = || {
            let hears = |to, from| f.store.try_native_media_read(to, Some(from)).is_ok();
            assert!(!hears(&sources[1], &candidate));
            [(0, 1), (1, 0)].map(|(to, from)| hears(&sources[to], &sources[from]))
        };
        let before = heard();
        let lease = prepare(&f, &sources, &candidate, &origin);
        let preparation = lease.preparation();
        let read = f.store.native_consultation_attempt_read(&lease).unwrap();
        let refused = f.store.begin_native_consultation(lease, read);
        let error = refused.map(drop).unwrap_err();
        assert_eq!(error.code, "unsupported-consultant", "{kind:?}");
        // It never began, so the reservation ends and the call goes on.
        let settled = f.store.settle_native_consultation_preparation(&preparation);
        assert!(settled.unwrap());
        assert_eq!(heard(), before);
    }
}

/// Once a consultation has an audience attempt, Core may act on it. The path
/// for one that never started must leave it alone from then on.
#[test]
fn a_consultation_with_an_audience_attempt_is_never_ended_as_unstarted() {
    let (f, sources, command, _) =
        consultation_reads::fixture_with_consultant(IdentityKind::Human, false);
    let (f, sources, candidate, origin, _) = prepare_private_fixture(f, sources, command.clone());
    let record = origin.record_id();
    let untouched = |when: &str| {
        let state = || {
            let c = f.store.connection().unwrap();
            crate::runtime_membership::topology::attempts::control::parent(&c, record)
                .unwrap()
                .unwrap()
                .progress
                .state
        };
        let before = state();
        assert!(!before.terminal());
        let ended =
            f.store
                .fail_native_consultation_preflight(record, &command, "preflight-timeout");
        assert_eq!(ended.map_err(|error| error.code), Ok(false), "{when}");
        assert_eq!(state(), before, "{when}");
    };
    drop(prepare(&f, &sources, &candidate, &origin));
    untouched("reserved");
    let (receipt, ()) = establish(&f, &sources, &candidate, &origin, |_, _, _, _, _| {
        untouched("started")
    });
    untouched("applied");
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store.complete_native_consultation(&receipt).unwrap();
}

#[test]
fn installed_private_audio_keeps_actual_epoch_until_original_scope_changes() {
    let formats =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let footprint = crate::EstablishedRtpFootprint {
        target: formats.clone(),
        source: Some(formats),
    };
    let ((f, sources, candidate, _, controller, receipt), (seal, original, _watcher)) =
        capture_started_fixture(
            IdentityKind::Human,
            |f, sources, candidate, attempt, read| {
                let watcher = f.store.start_media_authorization_watcher().unwrap();
                let seal = f
                    .store
                    .seal_native_private_consultation(attempt, read)
                    .unwrap();
                // A control status reader can own the command SQL mutex after the
                // exact Started receipt is sealed. All four private media directions
                // must still stage before the existing publication boundary.
                let held_sql = f.store.connection().unwrap();
                assert_eq!(
                    f.store.try_connection().err().unwrap().code,
                    "authority-busy"
                );
                let publication = crate::EstablishedRtpFootprint {
                    target: footprint.target.clone(),
                    source: None,
                };
                let mut other_routes = Vec::new();
                for origin in [&sources[0], candidate] {
                    other_routes.push(
                        f.store
                            .stage_native_private_audio(
                                origin,
                                None,
                                read,
                                &seal,
                                &publication,
                                |facts| {
                                    assert!(facts.source().is_none());
                                    Ok(())
                                },
                            )
                            .unwrap(),
                    );
                }
                other_routes.push(
                    f.store
                        .stage_native_private_audio(
                            &sources[0],
                            Some(candidate),
                            read,
                            &seal,
                            &footprint,
                            |_| Ok(()),
                        )
                        .unwrap(),
                );
                let provisional = f
                    .store
                    .stage_native_private_audio(
                        candidate,
                        Some(&sources[0]),
                        read,
                        &seal,
                        &footprint,
                        |facts| {
                            assert!(facts.permits_subscriptions());
                            assert_eq!(
                                facts.target().runtime_connection_id,
                                candidate.runtime_connection_id()
                            );
                            assert_eq!(
                                facts.source().unwrap().runtime_connection_id,
                                sources[0].runtime_connection_id()
                            );
                            Ok(())
                        },
                    )
                    .unwrap();
                assert!(provisional.expires_at() <= attempt.expires_at());
                assert!(f
                    .store
                    .stage_native_private_audio(
                        candidate,
                        Some(&sources[1]),
                        read,
                        &seal,
                        &footprint,
                        |_| Ok(()),
                    )
                    .is_err());
                assert!(other_routes.iter().all(|route| route.admit().is_ok()));
                assert!(provisional.admit().is_ok());
                let invalid_format = crate::EstablishedRtpFootprint {
                    target: [crate::EstablishedRtpFormat::new("audio", "pcma").unwrap()].into(),
                    source: footprint.source.clone(),
                };
                assert!(f
                    .store
                    .stage_native_private_audio(
                        candidate,
                        Some(&sources[0]),
                        read,
                        &seal,
                        &invalid_format,
                        |_| -> connect_protocol::Result<()> {
                            panic!("unadmitted codec reached installation")
                        },
                    )
                    .is_err());
                read.limit(crate::now()).unwrap();
                assert!(!read.current());
                assert!(f
                    .store
                    .stage_native_private_audio(
                        candidate,
                        Some(&sources[0]),
                        read,
                        &seal,
                        &footprint,
                        |_| -> connect_protocol::Result<()> {
                            panic!("expired read reached installation")
                        },
                    )
                    .is_err());
                drop(held_sql);
                (seal, provisional, watcher)
            },
        );

    let original_epoch = original.packet_epoch();
    {
        let writer = f.controlled_conversation_writer(0);
        assert!(f
            .store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &f.cid,
                crate::AuthorityMode::Read
            )
            .unwrap(),])
            .is_err());
        assert!(original_epoch.current());
        drop(writer);
    }

    // Neither does a durable write about this very consultation.
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    assert!(original_epoch.current());
    f.store.complete_native_consultation(&receipt).unwrap();
    let established = f
        .store
        .install_confirmed_native_private_audio(
            &candidate,
            Some(&sources[0]),
            &seal,
            &footprint,
            |_| Ok(()),
        )
        .unwrap();
    assert!(established.expires_at() > original.expires_at());
    let installed_epoch = established.packet_epoch();
    f.revoke_key(&controller);
    assert!(installed_epoch.current());
    f.revoke_key(&f.keys[2]);
    assert!(!installed_epoch.current());
    assert!(established.admit().is_err());
    assert!(established.is_terminal());
}

#[test]
fn native_private_lifetime_completes_at_the_recorded_switch_without_waiting_for_sound() {
    let (f, sources, candidate, origin, _, receipt) = established_fixture();
    let done = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(f.runtime_session().session.topology_revision, 4);
    assert!(f.private_lifetime(origin.record_id()).is_some());
    assert!(f
        .store
        .try_native_media_read(&candidate, Some(&sources[0]))
        .is_ok());
    // The first sound comes later. It is saved once, and the finished answer
    // stays as it was.
    let heard = || {
        f.store.connection().unwrap().query_row(
            "SELECT decoded_audio_observed FROM issued_native_consultations WHERE operation_record_id=?1",
            [origin.record_id()], |row| row.get::<_, bool>(0),
        ).unwrap()
    };
    assert!(!heard());
    for _ in 0..2 {
        f.store
            .record_native_consultation_decoded(&receipt)
            .unwrap();
        assert!(heard());
        assert_eq!(
            f.store.complete_native_consultation(&receipt).unwrap(),
            done
        );
    }
    // Nothing that happens after the switch turns it into a failure.
    assert!(f
        .store
        .record_native_consultation_interrupted(&receipt, "timeout")
        .is_err());
    assert_eq!(
        f.store.complete_native_consultation(&receipt).unwrap(),
        done
    );
}

#[test]
fn native_private_lifetime_does_not_infer_ai_context_readiness() {
    let not_established = |f: &Fixture, record: &str, state: OperationState| {
        assert!(f.private_lifetime(record).is_none());
        assert_eq!(f.operation_state(record), state);
        assert_eq!(f.runtime_session().session.topology_revision, 3);
    };
    // An AI colleague needs a confirmed provider context first. Until then no
    // private audio is even reserved for it.
    let (f, sources, candidate, origin, _) = unprepared_fixture(IdentityKind::Ai, false);
    let refused = f
        .store
        .try_native_consultation_scene_read(
            &origin,
            &crate::ConsultationMediaOrigin::Native(sources[1].clone()),
            &[&sources[0], &candidate]
                .map(|port| crate::ConsultationMediaOrigin::Native(port.clone())),
            &[sources[2].clone()],
            &[],
        )
        .and_then(|read| {
            let plan = audience_plan(&sources, &candidate, &origin);
            f.store.prepare_native_consultation(read, plan)
        });
    assert_eq!(refused.err().unwrap().code, "not-ready");
    assert_eq!(f.count("issued_native_consultations"), 0);
    not_established(&f, origin.record_id(), OperationState::Accepted);
}

#[test]
fn native_private_lifetime_outlives_execution_source_but_obeys_current_physical_authority() {
    let (f, sources, candidate, origin, controller, receipt) = established_fixture();
    let preparation_deadline = f.store.revalidate(&controller).unwrap().expires_at;
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    let done = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(done.state, OperationState::Completed);
    let result: connect_protocol::transitions::TransitionCompletion =
        serde_json::from_value(done.result.clone().unwrap()).unwrap();
    assert_eq!(result.admitted_connection_ids, [candidate.connection_id()]);
    assert_eq!(result.session_revision, 4);
    let lifetime = f.private_lifetime(origin.record_id()).unwrap();
    assert_eq!(
        (lifetime.primary.as_str(), lifetime.candidate.as_str()),
        (sources[0].connection_id(), candidate.connection_id())
    );
    assert!(!lifetime.restored);
    // The controller's credential ends. An expiry cannot be shortened after
    // issue, so use the revocation, which is the stricter end.
    f.revoke_key(&controller);
    {
        let read = f
            .store
            .try_native_media_read(&candidate, Some(&sources[0]))
            .unwrap();
        assert!(
            read.expires_at() > preparation_deadline,
            "established reads must not retain the original preparation deadline"
        );
    }
    assert!(f
        .store
        .try_native_media_read(&sources[0], Some(&candidate))
        .is_ok());
    assert!(f
        .store
        .try_native_media_read(&sources[2], Some(&sources[0]))
        .is_err());
    assert!(f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), candidate.clone()]
        )
        .is_err());
    assert_eq!(
        f.store.complete_native_consultation(&receipt).unwrap(),
        done
    );
    // No worker can take up the finished original again.
    assert!(!matches!(
        f.store.claim_transition(&f.keys[0], &done.operation_id, 30),
        Ok(Some(_))
    ));
    f.revoke_key(&f.keys[2]);
    assert!(f
        .store
        .try_native_media_read(&candidate, Some(&sources[0]))
        .is_err());
    assert!(
        !super::super::private_consultation::observation_source_current(
            &f.store,
            &f.store.connection().unwrap(),
            candidate.connection_id()
        )
        .unwrap()
    );
    // Historical completion retries never recreate or unretire a physical slot.
    assert_eq!(
        f.store.complete_native_consultation(&receipt).unwrap(),
        done
    );
}

#[test]
fn native_private_lifetime_recording_failure_rolls_back_completion_revision_and_binding() {
    let (f, _, _, origin, _, receipt) = established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    {
        f.store.connection().unwrap().execute_batch("CREATE TRIGGER isolated_private_completion_failure BEFORE INSERT ON durable_journal_facts BEGIN SELECT RAISE(ABORT,'isolated private completion storage failure'); END;").unwrap();
    }
    assert!(f.store.complete_native_consultation(&receipt).is_err());
    assert!(f.private_lifetime(origin.record_id()).is_none());
    assert_eq!(f.runtime_session().session.topology_revision, 3);
    assert_eq!(
        f.operation_state(origin.record_id()),
        OperationState::Preparing
    );
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER isolated_private_completion_failure;")
        .unwrap();
    let done = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(done.effects.len(), 1);
    assert_eq!(done.effects[0].attempt, 1);
    let replay = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(done, replay);
    assert_eq!(f.runtime_session().session.topology_revision, 4);
    assert!(f.private_lifetime(origin.record_id()).is_some());
}

#[test]
fn native_private_lifetime_refuses_unqualified_preparation_or_replaced_physical_generation() {
    {
        // A leg reported ready for another consultation root never completes,
        // so no candidate exists that a later lifetime could adopt.
        let (f, _, _, origin) = consultation_reads::fixture();
        let signed = candidate_request(&f, &origin, "closed-candidate", 2);
        let writer = f.offer_writer(&signed);
        let (lease, media) = f.begin_offer(2, &writer);
        let read = f
            .store
            .native_media_read_with_peer(&media, None, &writer)
            .unwrap();
        let mut ready = super::native_wire::offer_statements::runtime_ready(&lease, read.target());
        assert_eq!(
            ready.0.private_consultation.as_deref(),
            Some(origin.record_id())
        );
        ready.0.private_consultation = Some("other-root".into());
        assert_eq!(
            f.store
                .complete_native_offer_with_peer(&f.keys[2], &lease, &writer, &ready)
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(f.count("native_private_lifetimes"), 0);
    }
    let (f, _, candidate, _, _, receipt) = established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    // The engine lost this exact leg. Its slot advances to a new generation.
    f.retire_offer(&candidate);
    // The switch happened, so the consultation reads completed. The lost leg
    // gets no audio from that.
    let done = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert!(f.store.try_native_media_read(&candidate, None).is_err());
}

#[test]
fn native_private_lifetime_graph_commit_waits_for_current_media_readers() {
    let (f, sources, candidate, _, _, receipt) = established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    let f = Arc::new(f);
    let read = f
        .store
        .try_native_media_read(&candidate, Some(&sources[0]))
        .unwrap();
    let (started, ready) = std::sync::mpsc::channel();
    let (sender, result) = std::sync::mpsc::channel();
    let worker = f.clone();
    let thread = std::thread::spawn(move || {
        started.send(()).unwrap();
        sender
            .send(worker.store.complete_native_consultation(&receipt))
            .unwrap();
    });
    ready
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    assert!(result
        .recv_timeout(std::time::Duration::from_millis(60))
        .is_err());
    assert!(read.current());
    {
        let c = f.store.connection().unwrap();
        assert_eq!(
            runtime_session_on(&c, "session").session.topology_revision,
            3
        );
    }
    drop(read);
    let done = result
        .recv_timeout(std::time::Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert_eq!(done.state, OperationState::Completed);
    thread.join().unwrap();
}

#[test]
fn native_private_lifetime_preparation_custody_excludes_generic_workers_in_both_orders() {
    let (f, _, command, origin) = consultation_reads::fixture();
    let _candidate = candidate(&f, &origin);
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
        "reconciliation-required",
        "a generic worker never adopts an installed movement"
    );
    assert_eq!(f.count("issued_native_consultations"), 0);
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT state FROM private_execution_operations WHERE record_id=?1",
            [origin.record_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "accepted"
    );
    drop(c);
    let (g, _, other, source) = consultation_reads::fixture();
    // In the other order the generic claim comes first. It is refused too, so
    // the original custody can still register its own leg.
    assert!(g
        .store
        .claim_transition(&g.admin, &other.operation_id, 60)
        .unwrap()
        .is_none());
    let mut request = g.request(2, "registers-after-refused-generic-claim");
    request.intent.offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":source.record_id()});
    g.store
        .register_native_consultation_leg(&source, request.intent, &request.endpoint_id)
        .unwrap();
}

#[test]
fn native_private_lifetime_obeys_current_subscription_and_recipient_ceilings_before_and_after_completion(
) {
    for completed in [false, true] {
        for permission in ["subscription", "media"] {
            let (f, sources, candidate, _, _, receipt) = established_fixture();
            f.store
                .record_native_consultation_decoded(&receipt)
                .unwrap();
            if completed {
                f.store.complete_native_consultation(&receipt).unwrap();
            }
            // No command changes a credential's recipients after issue. Its
            // media permission is the other ceiling that can fall.
            f.drop_operation(
                &f.keys[2],
                if permission == "subscription" {
                    "stream.subscribe"
                } else {
                    "connection.offer"
                },
            );
            if completed {
                assert!(f.store.try_native_media_read(&candidate, None).is_err());
                assert!(f
                    .store
                    .try_native_media_read(&sources[0], Some(&candidate))
                    .is_err());
                assert_eq!(
                    f.store
                        .complete_native_consultation(&receipt)
                        .unwrap()
                        .state,
                    OperationState::Completed
                );
            } else {
                if permission == "subscription" {
                    let read = f
                        .store
                        .try_native_media_read(&candidate, Some(&sources[0]))
                        .unwrap();
                    assert!(!read.permits_subscriptions());
                    drop(read);
                } else {
                    assert!(f.store.try_native_media_read(&candidate, None).is_err());
                }
                // The answer to the consultation doesn't depend on what the
                // consultant may still do, and it gives no right back.
                f.store.complete_native_consultation(&receipt).unwrap();
                assert!(f.store.try_native_media_read(&candidate, None).is_err());
            }
        }
    }
}

fn owner_transfer_fixture() -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    Arc<NativeMediaOrigin>,
    crate::NativeConsultationOrigin,
    Vec<Arc<NativeMediaOrigin>>,
) {
    finish_first_consultation(established_owner_fixture())
}

fn finish_first_consultation(
    (f, sources, candidate, consultation, _, receipt): EstablishedFixture,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    Arc<NativeMediaOrigin>,
    crate::NativeConsultationOrigin,
    Vec<Arc<NativeMediaOrigin>>,
) {
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store.complete_native_consultation(&receipt).unwrap();
    let chosen = vec![sources[0].clone(), candidate.clone(), sources[1].clone()];
    // The general consultation fixture includes a fourth isolated leg. End that
    // incarnation before transferring the three live endpoints to the owner.
    f.retire_offer(&sources[2]);
    (f, sources, candidate, consultation, chosen)
}

fn second_owner_primary(f: &Fixture) -> crate::Store {
    let installation = f.store.require_runtime_owner().unwrap();
    crate::Store::open_with_ownership(f.store.path(), f.store.limits.clone(), &installation)
        .unwrap()
}

pub(super) fn admit_owned_handoff(
    f: &Fixture,
    command: &connect_protocol::transitions::TransitionCommand,
) {
    admit_owned_handoff_by(f, command, 0);
}

fn admit_owned_handoff_by(
    f: &Fixture,
    command: &connect_protocol::transitions::TransitionCommand,
    actor: usize,
) {
    let request = crate::PeerAuthorityRequest {
        credentials: vec![f.keys[actor].clone()],
        device: crate::PeerDeviceClaim {
            id: format!("device-{actor}"),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: format!("native-key-{actor}"),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::Transition(command.clone()),
    };
    let proof = f.admit(&request);
    f.store
        .admit_transition_with_peer(&f.keys[actor], command.clone(), &proof)
        .unwrap();
}

fn owner_with_committed_consultation(
    secondaries: bool,
) -> (
    Fixture,
    Option<crate::Store>,
    crate::NativeSessionReservation,
) {
    use connect_protocol::transitions::{
        OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
    };
    let (f, sources, candidate, consultation, chosen) = owner_transfer_fixture();
    // ORCH-HANDOFF requires active engagement. Completing the consultation
    // records its private cut only. Publish engagement through the same host
    // that owns the accepted Session before freezing the three endpoints.
    f.engage_session();
    assert_eq!(f.runtime_session().session.state, "active");
    super::handoff_reads::add_policy(&f, 0);
    let second = secondaries.then(|| second_owner_primary(&f));
    f.store
        .install_native_session_owner(
            "session",
            consultation.record_id(),
            sources[0].connection_id(),
            candidate.connection_id(),
            sources[1].connection_id(),
            &chosen,
        )
        .unwrap();
    let owner = f.store.native_session_owner("session").unwrap();
    let rev: u64 = runtime_session_on(&f.store.connection().unwrap(), "session")
        .session
        .topology_revision;
    let command = TransitionCommand {
        operation_id: "owner-cut".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(sources[0].connection_id().into()),
        expected_revision: rev,
        intent: TransitionIntent::Handoff {
            source_participant: f.pids[0].clone(),
            target_participant: f.pids[2].clone(),
            retained_connid: sources[1].connection_id().into(),
            candidate_connid: Some(candidate.connection_id().into()),
            outgoing: OutgoingDisposition::Observe,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: [
            ("policy_ref".into(), json!(candidate.offer_record_id())),
            (
                "consultation_record_id".into(),
                json!(consultation.record_id()),
            ),
        ]
        .into_iter()
        .collect(),
    };
    admit_owned_handoff(&f, &command);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(2));
    let origin = f
        .store
        .owned_native_handoff_origin(&f.keys[0], command, &wait)
        .unwrap();
    let reservation = owner
        .reserve(&origin, "immutable-plan", crate::now() + 55)
        .unwrap();
    assert!(reservation.current());
    (f, second, reservation)
}

#[test]
fn rust_session_owner_coordinated_commit_withdraws_reservation_before_physical_entry() {
    let (f, _, reservation) = owner_with_committed_consultation(false);
    let admin = f.store.revalidate(&f.admin).unwrap();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let unrelated = f
        .store
        .issue(
            &identity,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 60,
        )
        .unwrap();
    f.store.revoke(&admin, &unrelated.id).unwrap();
    assert!(
        reservation.current(),
        "an unrelated credential change stopped a live handoff"
    );
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(
        !reservation.current(),
        "incoming endpoint credential revocation was missed"
    );
    assert!(reservation
        .with_cut(|| panic!("revoked handoff reached adapter"), |_: &()| true)
        .is_err());
    assert!(!reservation.was_published());
}

// The mounted installation owns its endpoint revisions in the provisioning
// journal. Re-verify the existing candidate through the second Store.
fn revise_candidate(f: &Fixture, second: &crate::Store) {
    let id = &f.endpoints[2];
    let result = second
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "reverify-owner-candidate".into(),
                endpoint_id: id.clone(),
                expected_revision: 1,
                evidence_ref: "renewed-endpoint-evidence".into(),
            },
        )
        .unwrap();
    let ProvisioningOutcome::Endpoint {
        endpoint_id,
        revision,
        ..
    } = result
    else {
        panic!("expected a verified endpoint");
    };
    assert_eq!(endpoint_id, *id);
    assert_eq!(revision, 2);
}

#[test]
fn rust_session_owner_preopened_second_writer_fences_endpoint_revision_before_cut() {
    let (f, second, reservation) = owner_with_committed_consultation(true);
    let second = second.unwrap();
    assert!(Arc::ptr_eq(
        &second.native_session_owner("session").unwrap(),
        reservation.owner()
    ));
    let installation = f.store.require_runtime_owner().unwrap();
    let later =
        crate::Store::open_with_ownership(f.store.path(), f.store.limits.clone(), &installation)
            .unwrap();
    // The later handle uses the same writer admission rules and current owner.
    assert!(Arc::ptr_eq(
        &later.native_session_owner("session").unwrap(),
        reservation.owner()
    ));
    // Observe the real append on its way into SQLite. The old publication
    // stays current up to the precommit fence and is closed before visibility.
    let observed = Arc::new(std::sync::OnceLock::new());
    let capture = observed.clone();
    let pending = reservation.clone();
    let boundary = second.authority_writer_boundary.clone();
    second.connection().unwrap().commit_hook(Some(move || {
        let before = pending.current();
        let veto = boundary.before_commit();
        let _ = capture.set((before, pending.current(), veto));
        veto
    }));
    revise_candidate(&f, &second);
    let boundary = second.authority_writer_boundary.clone();
    second
        .connection()
        .unwrap()
        .commit_hook(Some(move || boundary.before_commit()));
    assert_eq!(observed.get(), Some(&(true, false, false)));
    assert!(
        !reservation.current(),
        "second Store writer bypassed owner generation"
    );
    assert!(reservation
        .with_cut(|| panic!("changed endpoint reached media"), |_: &()| true)
        .is_err());
    assert!(!reservation.was_published());
}

#[test]
fn rust_session_owner_changed_after_writer_release_never_activates_stale_capture() {
    let (f, sources, candidate, consultation, chosen) = owner_transfer_fixture();
    let second = second_owner_primary(&f);
    let result = f.store.install_native_session_owner_in(
        "session",
        consultation.record_id(),
        sources[0].connection_id(),
        candidate.connection_id(),
        sources[1].connection_id(),
        &chosen,
        || {
            let pending = second.native_session_owner("session").unwrap();
            assert!(
                !pending.eligible(),
                "pending authority became usable before activation"
            );
            revise_candidate(&f, &second);
        },
    );
    assert_eq!(result.unwrap_err().code, "forbidden");
    assert!(!second.native_session_owner("session").unwrap().eligible());
}

#[test]
fn rust_session_owner_restores_publication_after_a_vetoed_commit_and_savepoint_rollback() {
    let (f, second, reservation) = owner_with_committed_consultation(true);
    let second = second.unwrap();
    let endpoint = f.request(2, "closed-candidate").endpoint_id;
    let writer = f.controlled_conversation_writer(2);
    {
        let c = second.connection_with_authority(&writer).unwrap();
        // A veto of an actual Durable append fences the installation.
        // Stage its exact production dependency under a disposable SQL unit
        // to test rollback without losing the installation for the next case.
        c.execute_batch("CREATE TEMP TABLE owner_commit_probe(id INTEGER PRIMARY KEY); BEGIN IMMEDIATE; INSERT INTO owner_commit_probe DEFAULT VALUES;").unwrap();
        let boundary = second.authority_writer_boundary.clone();
        boundary.stage_provisioning("endpoint", &endpoint).unwrap();
        let pending = reservation.clone();
        let observed = Arc::new(std::sync::OnceLock::new());
        let capture = observed.clone();
        c.commit_hook(Some(move || {
            let veto = boundary.before_commit();
            let _ = capture.set((veto, pending.current()));
            true
        }));
        assert!(c.execute_batch("COMMIT").is_err());
        let boundary = second.authority_writer_boundary.clone();
        c.commit_hook(Some(move || boundary.before_commit()));
        assert_eq!(observed.get(), Some(&(false, false)));
    }
    assert!(
        reservation.current(),
        "a rejected SQLite commit retired an admitted original"
    );
    {
        let c = second.connection_with_authority(&writer).unwrap();
        c.execute_batch("BEGIN IMMEDIATE; SAVEPOINT tentative_endpoint")
            .unwrap();
        // The savepoint protocol uses a transactional dependency token.
        // Exercise the actual callbacks, including the proposed suspension,
        // without creating a second copy of the endpoint directory.
        let staged: i64 = c
            .query_row(
                "SELECT connect_store_established_route_change_v1('owner-endpoint',?1,NULL)",
                [&endpoint],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(staged, 1);
        c.execute(
            "INSERT INTO temp.connect_owner_committed(token)
             SELECT token FROM (SELECT connect_live_session_change_token_v1('owner-endpoint',?1,NULL) AS token)
             WHERE token IS NOT NULL",
            [&endpoint],
        ).changed();
        c.execute_batch("ROLLBACK TO tentative_endpoint; RELEASE tentative_endpoint")
            .unwrap();
        c.execute("INSERT INTO owner_commit_probe DEFAULT VALUES", [])
            .changed();
        c.execute_batch("COMMIT").unwrap();
    }
    assert!(
        reservation.current(),
        "a rolled-back savepoint retired healthy media authority"
    );
    drop(writer);
    revise_candidate(&f, &second);
    assert!(
        !reservation.current(),
        "actual committed withdrawal was reopened"
    );
}

#[test]
fn installed_private_offer_requires_the_registered_peer_and_exact_pair_while_store_is_occupied() {
    let (f, _sources, _, original) = consultation_reads::fixture();
    let request = candidate_request(&f, &original, "signed-private", 2);
    let mut pair = [0, 2].map(|i| f.store.revalidate(&f.keys[i]).unwrap().identity_id);
    pair.sort();
    f.store.endpoint_directory().unwrap();
    let _occupied = f.store.connection().unwrap();
    let admit = |request: &crate::PeerAuthorityRequest| {
        f.store.admit_session_offer_peer(
            request,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
    };
    let proof = admit(&request).unwrap();
    assert!(proof.admitted_session_offer());
    let prepared = f.store.plan_session_offer(&f.keys[2], &proof).unwrap();
    assert_eq!(prepared.audience().unwrap().recipients(), pair.as_slice());
    assert_eq!(
        prepared.view().private_consultation.as_deref(),
        Some(original.record_id())
    );
    assert!(!prepared.view().handoff_preparation);
    assert_eq!(prepared.view().endpoint_capabilities, ["audio"]);
    drop(proof);
    let mut another = f.enrolled_request(1, "signed-private");
    another.command = request.command.clone();
    assert!(admit(&another).is_err());
    for tamper in ["strip", "parent", "coexist", "operation"] {
        let mut changed = request.clone();
        let crate::PeerCommand::NativeConnectionOffer(wire) = &mut changed.command else {
            panic!()
        };
        match tamper {
            "strip" => {
                wire.offer
                    .as_object_mut()
                    .unwrap()
                    .remove("private_consultation");
            }
            "parent" => {
                wire.offer["private_consultation"]["operation_record_id"] = "another".into()
            }
            "coexist" => {
                wire.offer["handoff_preparation"] =
                    json!({"profile":"connect-handoff-preparation-v1"})
            }
            _ => wire.operation_id.push('x'),
        }
        assert!(admit(&changed).is_err(), "{tamper}");
    }
}
