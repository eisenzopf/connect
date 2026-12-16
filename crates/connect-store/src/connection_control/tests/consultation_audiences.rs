//! Controlled durable content fences and captured media progress, no Core IO.
use super::*;
use crate::NativeMediaOrigin;
use std::sync::Arc;
mod credential_refresh;
mod session_owner;
pub(super) fn candidate(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
) -> Arc<NativeMediaOrigin> {
    candidate_profile(f, origin, true)
}
fn candidate_profile(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
    qualified: bool,
) -> Arc<NativeMediaOrigin> {
    candidate_named(f, origin, qualified, "closed-candidate")
}
pub(super) fn candidate_named(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
    qualified: bool,
    name: &str,
) -> Arc<NativeMediaOrigin> {
    candidate_for_actor(f, origin, qualified, name, 2)
}

fn candidate_for_actor(
    f: &Fixture,
    origin: &crate::NativeConsultationOrigin,
    qualified: bool,
    name: &str,
    actor: usize,
) -> Arc<NativeMediaOrigin> {
    let parent = origin.record_id().to_owned();
    let mut request = f.request(actor, name);
    request.intent.session_id = origin.request().session_id.clone();
    request.intent.offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()});
    f.store
        .register_native_consultation_leg(origin, request.intent.clone(), &request.endpoint_id)
        .unwrap();
    let signed = crate::PeerAuthorityRequest {
        credentials: vec![f.keys[actor].clone()],
        device: crate::PeerDeviceClaim {
            id: format!("device-{actor}"),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: format!("native-key-{actor}"),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(request.intent),
    };
    let proof = f.admit(&signed);
    f.store
        .prepare_native_offer_with_peer(
            &f.keys[actor],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[actor], &proof)
        .unwrap()
        .unwrap();
    let origin = f
        .store
        .native_media_origin_with_peer(&f.keys[actor], &proof, &lease)
        .unwrap();
    drop(proof);
    let writer = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Write,
        )
        .unwrap()])
        .unwrap();
    let mut c = f.store.connection_with_authority(&writer).unwrap();
    let tx = c.transaction().unwrap();
    tx.execute(
        "UPDATE operation_effects SET state='confirmed' WHERE id=?1",
        [lease.effect_id()],
    )
    .unwrap();
    tx.execute("UPDATE connections SET state='ready',revision=1,observed_runtime_id=?2,readiness_json=?3 WHERE id=?1",params![lease.connection_id(),f.store.runtime_epoch(),json!({"streams":["audio"],"stream_revision":2,"participant_revision":1}).to_string()]).unwrap();
    tx.execute(
        "UPDATE operations SET state='completed',result_json=?2 WHERE record_id=?1",
        params![lease.record_id(),json!({"private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":if qualified{parent.as_str()}else{"other-root"},"prepared_muted":true},"stream_revision":2}).to_string()],
    )
    .unwrap();
    tx.execute("INSERT INTO native_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation) VALUES(?1,?2,?3,1)",params![lease.record_id(),lease.connection_id(),f.store.runtime_epoch()]).unwrap();
    tx.commit().unwrap();
    origin
}
pub(super) fn prepare(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &crate::NativeConsultationOrigin,
) -> crate::NativeConsultationLease {
    let (p, r, c, outside) = (
        sources[0].runtime_connection_id(),
        sources[1].runtime_connection_id(),
        candidate.runtime_connection_id(),
        sources[2].runtime_connection_id(),
    );
    let plan = json!({"operation_id":origin.record_id(),"audience_revision":0,"private_connections":[p,c],"receivers":{p:[c],c:[p],r:[]},"activate_muted":c,"expected_receiver_revisions":{p:1,r:1,c:2,outside:1}});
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
            "SELECT started FROM native_consultation_attempts WHERE operation_record_id=?1",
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
        let (f, sources, command, origin) = consultation_reads::fixture();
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
    capture_started_fixture_in(true, true, |_, _, _, _, _| ()).0
}
pub(super) fn established_fixture() -> EstablishedFixture {
    established_fixture_with_preparation(true)
}
fn established_fixture_with_preparation(qualified: bool) -> EstablishedFixture {
    capture_started_fixture(qualified, |_, _, _, _, _| ()).0
}

pub(in crate::connection_control::tests) fn capture_started_fixture<T>(
    qualified: bool,
    capture: impl FnOnce(
        &Fixture,
        &[Arc<NativeMediaOrigin>],
        &Arc<NativeMediaOrigin>,
        &crate::NativeConsultationAttempt,
        &mut crate::NativeConsultationRead,
    ) -> T,
) -> (EstablishedFixture, T) {
    capture_started_fixture_in(qualified, false, capture)
}
fn capture_started_fixture_in<T>(
    qualified: bool,
    observe: bool,
    capture: impl FnOnce(
        &Fixture,
        &[Arc<NativeMediaOrigin>],
        &Arc<NativeMediaOrigin>,
        &crate::NativeConsultationAttempt,
        &mut crate::NativeConsultationRead,
    ) -> T,
) -> (EstablishedFixture, T) {
    let (f, sources, command, _) = consultation_reads::fixture_for_handoff(observe);
    {
        // This is ordinary controlled setup, not adversarial corruption. The
        // origins above are metadata only: no packet/consultation Read survives
        // here. Use the real actor Identity + full Conversation writer, then
        // pin that exact proof to this SQL connection before either mutation.
        let writer = f.controlled_conversation_writer(2);
        let c = f.store.connection_with_authority(&writer).unwrap();
        assert_eq!(c.execute("UPDATE identities SET kind='human' WHERE id=(SELECT identity_id FROM participants WHERE participant_id=?1)",[&f.pids[2]]).unwrap(), 1);
        assert_eq!(
            c.execute(
                "UPDATE participants SET kind='human' WHERE participant_id=?1",
                [&f.pids[2]],
            )
            .unwrap(),
            1
        );
    }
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
    let candidate = candidate_profile(&f, &origin, qualified);
    let lease = prepare(&f, &sources, &candidate, &origin);
    let plan = lease.plan().unwrap();
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, mut read) = f.store.begin_native_consultation(lease, read).unwrap();
    let captured = capture(&f, &sources, &candidate, &attempt, &mut read);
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
    (
        (f, sources, candidate, origin, controller, receipt),
        captured,
    )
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
    let ((f, sources, candidate, origin, controller, receipt), (seal, original, _watcher)) =
        capture_started_fixture(true, |f, sources, candidate, attempt, read| {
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
        });

    let original_epoch = original.packet_epoch();
    {
        let writer = f.controlled_conversation_writer(0);
        let c = f.store.connection_with_authority(&writer).unwrap();
        assert!(f
            .store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &f.cid,
                crate::AuthorityMode::Read
            )
            .unwrap(),])
            .is_err());
        c.execute(
            "UPDATE native_consultation_attempts SET applied_json=applied_json WHERE operation_record_id=?1",
            [origin.record_id()],
        ).unwrap();
        assert!(original_epoch.current());
    }

    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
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
    {
        let actor = f.store.revalidate(&controller).unwrap();
        let scope =
            crate::AuthorityScope::identity(&actor.identity_id, crate::AuthorityMode::Write)
                .unwrap();
        let writer = f.store.try_acquire_authority(&[scope]).unwrap();
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE credentials SET revoked=1 WHERE id=?1",
            [&controller],
        )
        .unwrap();
        assert!(installed_epoch.current());
    }
    {
        let writer = f.controlled_conversation_writer(2);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[2]])
            .unwrap();
        assert!(!installed_epoch.current());
        assert!(!established.is_terminal());
        drop(c);
        assert!(established.is_terminal());
    }
}

#[test]
fn native_private_lifetime_requires_decoded_media_and_does_not_infer_ai_context_readiness() {
    let (f, _, candidate, _, _, receipt) = established_fixture();
    assert!(f.store.complete_native_consultation(&receipt).is_err());
    assert_eq!(f.count("native_private_lifetimes"), 0);
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    {
        let writer = f.controlled_conversation_writer(2);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute("UPDATE identities SET kind='ai' WHERE id=(SELECT identity_id FROM connections WHERE id=?1)",[candidate.connection_id()]).unwrap();
    }
    assert!(f
        .store
        .complete_native_consultation(&receipt)
        .unwrap()
        .is_none());
    assert_eq!(f.count("native_private_lifetimes"), 0);
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT state FROM operations WHERE operation_id='native-consultation'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "preparing"
    );
    assert_eq!(
        c.query_row(
            "SELECT topology_revision FROM sessions WHERE id='session'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        3
    );
}

#[test]
fn native_private_lifetime_outlives_execution_source_but_obeys_current_physical_authority() {
    let (f, sources, candidate, origin, controller, receipt) = established_fixture();
    let preparation_deadline = f.store.revalidate(&controller).unwrap().expires_at;
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    let done = f
        .store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    assert_eq!(
        done.state,
        connect_protocol::transitions::OperationState::Completed
    );
    let result: connect_protocol::transitions::TransitionCompletion =
        serde_json::from_value(done.result.clone().unwrap()).unwrap();
    assert_eq!(result.admitted_connection_ids, [candidate.connection_id()]);
    assert_eq!(result.session_revision, 4);
    assert_eq!(f.count("native_private_lifetimes"), 1);
    {
        let identity = f.store.revalidate(&controller).unwrap().identity_id;
        let writer = f
            .store
            .try_acquire_authority(&[crate::AuthorityScope::identity(
                &identity,
                crate::AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap();
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE credentials SET expires_at=?2 WHERE id=?1",
            params![controller, crate::now() - 1],
        )
        .unwrap();
    }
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
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap(),
        done
    );
    {
        let identity = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
        let writer = f
            .store
            .try_acquire_authority(&[crate::AuthorityScope::identity(
                &identity,
                crate::AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap();
        let c = f.store.connection_with_authority(&writer).unwrap();
        assert!(c.query_row("SELECT lease_owner IS NULL AND worker_runtime IS NULL FROM operations WHERE record_id=?1",[origin.record_id()],|r|r.get::<_,bool>(0)).unwrap());
        c.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[2]])
            .unwrap();
    }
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
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap(),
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
        f.store.connection().unwrap().execute_batch("CREATE TRIGGER isolated_private_completion_failure BEFORE INSERT ON journal WHEN json_extract(NEW.data_json,'$.state')='completed' BEGIN SELECT RAISE(ABORT,'isolated private completion storage failure'); END;").unwrap();
    }
    assert!(f.store.complete_native_consultation(&receipt).is_err());
    assert_eq!(f.count("native_private_lifetimes"), 0);
    {
        let c = f.store.connection().unwrap();
        assert_eq!(
            c.query_row(
                "SELECT topology_revision FROM sessions WHERE id='session'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            3
        );
        assert_eq!(
            c.query_row(
                "SELECT state FROM operations WHERE record_id=?1",
                [origin.record_id()],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "preparing"
        );
        c.execute_batch("DROP TRIGGER isolated_private_completion_failure;")
            .unwrap();
    }
    let done = f
        .store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    assert_eq!(
        done.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(done.effects.len(), 1);
    assert_eq!(done.effects[0].attempt, 1);
    let replay = f
        .store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    assert_eq!(done, replay);
    assert_eq!(f.count("native_private_lifetimes"), 1);
}

#[test]
fn native_private_lifetime_refuses_unqualified_preparation_or_replaced_physical_generation() {
    for replace in [false, true] {
        let (f, _, candidate, _, _, receipt) = established_fixture_with_preparation(replace);
        f.store
            .record_native_consultation_decoded(&receipt)
            .unwrap();
        {
            let writer = f.controlled_conversation_writer(2);
            let c = f.store.connection_with_authority(&writer).unwrap();
            if replace {
                c.execute(
                    "UPDATE connections SET generation=generation+1 WHERE id=?1",
                    [candidate.connection_id()],
                )
                .unwrap();
            }
        }
        assert!(f.store.complete_native_consultation(&receipt).is_err());
        assert_eq!(f.count("native_private_lifetimes"), 0);
        let c = f.store.connection().unwrap();
        assert_eq!(
            c.query_row(
                "SELECT topology_revision FROM sessions WHERE id='session'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            3
        );
    }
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
            c.query_row(
                "SELECT topology_revision FROM sessions WHERE id='session'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            3
        );
    }
    drop(read);
    let done = result
        .recv_timeout(std::time::Duration::from_secs(3))
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        done.state,
        connect_protocol::transitions::OperationState::Completed
    );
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
        "conflict"
    );
    assert_eq!(f.count("native_consultation_attempts"), 0);
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT state FROM operations WHERE record_id=?1",
            [origin.record_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "accepted"
    );
    drop(c);
    let (g, _, other, source) = consultation_reads::fixture();
    assert!(g
        .store
        .claim_transition(&g.admin, &other.operation_id, 60)
        .unwrap()
        .is_some());
    let mut request = g.request(2, "cannot-register-after-generic-claim");
    request.intent.offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":source.record_id()});
    assert!(g
        .store
        .register_native_consultation_leg(&source, request.intent, &request.endpoint_id)
        .is_err());
    assert_eq!(g.count("native_consultation_legs"), 0);
}

#[test]
fn native_private_lifetime_obeys_current_subscription_and_recipient_ceilings_before_and_after_completion(
) {
    for completed in [false, true] {
        for permission in ["subscription", "recipient"] {
            let (f, sources, candidate, _, _, receipt) = established_fixture();
            f.store
                .record_native_consultation_decoded(&receipt)
                .unwrap();
            if completed {
                f.store
                    .complete_native_consultation(&receipt)
                    .unwrap()
                    .unwrap();
            }
            let mut scope = f.store.revalidate(&f.keys[2]).unwrap().scope;
            match permission {
                "subscription" => scope
                    .operations
                    .retain(|operation| operation != "stream.subscribe"),
                "recipient" => scope.recipients.clear(),
                _ => unreachable!(),
            }
            {
                let identity = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
                let writer = f
                    .store
                    .try_acquire_authority(&[crate::AuthorityScope::identity(
                        &identity,
                        crate::AuthorityMode::Write,
                    )
                    .unwrap()])
                    .unwrap();
                let c = f.store.connection_with_authority(&writer).unwrap();
                c.execute(
                    "UPDATE credentials SET operations=?2,recipients=?3 WHERE id=?1",
                    params![
                        f.keys[2],
                        serde_json::to_string(&scope.operations).unwrap(),
                        serde_json::to_string(&scope.recipients).unwrap()
                    ],
                )
                .unwrap();
            }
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
                        .unwrap()
                        .state,
                    connect_protocol::transitions::OperationState::Completed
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
                assert!(f.store.complete_native_consultation(&receipt).is_err());
                assert_eq!(f.count("native_private_lifetimes"), 0);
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
    let ((f, sources, candidate, consultation, _, receipt), ()) =
        capture_started_fixture_in(true, true, |_, _, _, _, _| {});
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    let chosen = vec![sources[0].clone(), candidate.clone(), sources[1].clone()];
    {
        // The general consultation fixture includes a fourth isolated leg. End that
        // incarnation before transferring the three live endpoints to the owner.
        let writer = f.controlled_conversation_writer(2);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
            [sources[2].connection_id()],
        )
        .unwrap();
    }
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
    let rev: u64 = f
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
    {
        let writer = f.controlled_conversation_writer(2);
        let mut c = second.connection_with_authority(&writer).unwrap();
        let tx = c.transaction().unwrap();
        let changed = tx
            .execute(
                "UPDATE endpoints SET revision=revision+1 WHERE id=?1",
                [f.request(2, "closed-candidate").endpoint_id],
            )
            .unwrap();
        assert_eq!(changed, 1);
        assert!(
            reservation.current(),
            "an uncommitted write was visible publicly"
        );
        tx.commit().unwrap();
    }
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
    let writer = f.controlled_conversation_writer(2);
    let endpoint = f.request(2, "closed-candidate").endpoint_id;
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
            let c = second.connection_with_authority(&writer).unwrap();
            assert_eq!(
                c.execute(
                    "UPDATE endpoints SET revision=revision+1 WHERE id=?1",
                    [endpoint]
                )
                .unwrap(),
                1
            );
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
        let boundary = second.authority_writer_boundary.clone();
        let pending = reservation.clone();
        c.commit_hook(Some(move || {
            assert!(!boundary.before_commit());
            assert!(
                !pending.current(),
                "publication remained open during precommit"
            );
            true // SQLite aborts and rolls this exact transaction back
        }));
        assert!(c
            .execute(
                "UPDATE endpoints SET revision=revision+1 WHERE id=?1",
                [&endpoint]
            )
            .is_err());
        let boundary = second.authority_writer_boundary.clone();
        c.commit_hook(Some(move || boundary.before_commit()));
    }
    assert!(
        reservation.current(),
        "a rejected SQLite commit retired an admitted original"
    );
    {
        let c = second.connection_with_authority(&writer).unwrap();
        c.execute_batch("BEGIN IMMEDIATE; SAVEPOINT tentative_endpoint")
            .unwrap();
        c.execute(
            "UPDATE endpoints SET revision=revision+1 WHERE id=?1",
            [&endpoint],
        )
        .unwrap();
        c.execute_batch("ROLLBACK TO tentative_endpoint; RELEASE tentative_endpoint")
            .unwrap();
        c.execute(
            "UPDATE endpoints SET revision=revision WHERE id=?1",
            [&endpoint],
        )
        .unwrap();
        c.execute_batch("COMMIT").unwrap();
    }
    assert!(
        reservation.current(),
        "a rolled-back savepoint retired healthy media authority"
    );
    {
        let c = second.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE endpoints SET revision=revision+1 WHERE id=?1",
            [&endpoint],
        )
        .unwrap();
    }
    assert!(
        !reservation.current(),
        "actual committed withdrawal was reopened"
    );
}
