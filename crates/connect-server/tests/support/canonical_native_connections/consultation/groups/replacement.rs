//! Public replacement now owns a real Core ticket, with original media intact.
use super::*;
#[path = "replacement/activation.rs"]
mod activation;
#[path = "replacement/av.rs"]
mod av;
#[path = "replacement/decoded_readiness.rs"]
pub(super) mod decoded_readiness;
#[cfg(feature = "test-support")]
#[path = "replacement/final_control.rs"]
mod final_control;
#[path = "replacement/start_replay.rs"]
mod start_replay;
#[cfg(feature = "test-support")]
#[path = "replacement/successor_first.rs"]
mod successor_first;
async fn wait_prepared(f: &Fixture, key: &str, operation: &str) -> OperationRecord {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let record = status(f, key, operation).await;
        // E-e: the confirmed prepare effect is the owner's Prepared phase;
        // strict gate 1 lets the public record say Preparing only after it.
        if record.state == OperationState::Preparing
            && phase_count(&inspect(f, key, operation).await, "Prepared") == 1
        {
            return record;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "preparation did not settle: {record:?}"
        );
        assert!(
            !matches!(
                record.state,
                OperationState::Failed | OperationState::Unknown | OperationState::Cancelled
            ),
            "{record:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
async fn stopped(f: &Fixture, key: &str, op: &str, state: OperationState) {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let r = status(f, key, op).await;
        if r.state == state
            && f.server
                .service
                .canonical_runtime_snapshot()
                .unwrap()
                .replacement_preparations
                == 0
        {
            assert!(r.result.is_none());
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "preparation not stopped: {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
#[tokio::test]
async fn production_replacement_prepares_actual_core_once_preserves_audio_and_cancels_without_allocating(
) {
    exercise_replacement(false).await;
}
#[tokio::test]
async fn production_replacement_allocates_exact_core_reservation_from_signed_target_without_media_or_duplicate_io(
) {
    exercise_replacement(true).await;
}
#[tokio::test]
async fn production_replacement_negotiates_generation_two_resources_with_signed_target_confirmation_and_initial_mute(
) {
    exercise_replacement_stage(true, true).await;
}
async fn exercise_replacement(allocate: bool) {
    exercise_replacement_stage(allocate, false).await;
}
#[tokio::test]
async fn production_replacement_bad_signed_parameters_retire_uncertain_native_start_without_retry()
{
    exercise_replacement_phase(true, true, true).await;
}
async fn exercise_replacement_stage(allocate: bool, start_media: bool) {
    exercise_replacement_phase(allocate, start_media, false).await;
}
#[tokio::test]
async fn production_replacement_actual_movement_keeps_generation_two_audio_after_old_authority_retires(
) {
    exercise_replacement_mode(true, true, false, true, false).await;
}
async fn exercise_replacement_phase(allocate: bool, start_media: bool, reject_answer: bool) {
    exercise_replacement_mode(allocate, start_media, reject_answer, false, false).await;
}
async fn exercise_replacement_mode(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
) {
    exercise_replacement_with_sdk(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        None,
    )
    .await
}
pub(super) async fn exercise_replacement_with_sdk(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
) {
    exercise_replacement_with_control(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        false,
        None,
        false,
    )
    .await
}
pub(super) async fn exercise_node_replacement_case(
    algorithm: &'static str,
    movement: bool,
    deferred_projection: bool,
    case: (bool, bool, bool),
) {
    assert!(super::super::sdk_controls::NodeMovementProbe::enabled());
    exercise_replacement_with_control(
        movement,
        movement,
        false,
        movement,
        deferred_projection,
        Some(algorithm),
        false,
        Some(case),
        false,
    )
    .await;
}
pub(super) async fn exercise_node_candidate_replacement_case(algorithm: &'static str) {
    assert!(super::super::sdk_controls::NodeMovementProbe::enabled());
    exercise_replacement_with_control(
        true,
        true,
        false,
        true,
        false,
        Some(algorithm),
        false,
        Some((false, false, false)),
        true,
    )
    .await;
}
async fn exercise_replacement_with_control(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
) {
    exercise_replacement_with_av_control(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        mcp,
        selected_case,
        candidate_target,
        false,
        ActivationAudit::None,
    )
    .await;
}
#[derive(Clone, Copy)]
enum ActivationAudit {
    None,
    #[cfg(feature = "test-support")]
    FinalControl(final_control::Case),
    #[cfg(feature = "test-support")]
    SuccessorOriginal,
    #[cfg(feature = "test-support")]
    SuccessorNegative(successor_first::negatives::Case),
    #[cfg(feature = "test-support")]
    RouteEnrollment(activation::route_enrollment::Boundary),
    #[cfg(feature = "test-support")]
    Continuation(activation::continuation::Case),
    RevokeBeforeReady,
    #[cfg(feature = "test-support")]
    PreparationCadence(decoded_readiness::cadence::Case),
    #[cfg(feature = "test-support")]
    RefuseBeforeCore,
    #[cfg(feature = "test-support")]
    RetireAtPublication,
    #[cfg(feature = "test-support")]
    RetireDuringPublication,
    #[cfg(feature = "test-support")]
    RefuseDataObserver,
    #[cfg(feature = "test-support")]
    LifecycleRegistryBusy,
}
impl ActivationAudit {
    fn data_observer(self) -> bool {
        #[cfg(feature = "test-support")]
        {
            matches!(self, Self::RefuseDataObserver)
        }
        #[cfg(not(feature = "test-support"))]
        {
            false
        }
    }
}
async fn exercise_replacement_with_av_control(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
    av: bool,
    activation_audit: ActivationAudit,
) {
    exercise_replacement_with_av_transfer(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        mcp,
        selected_case,
        candidate_target,
        av,
        activation_audit,
        false,
    )
    .await;
}
// The body below is one large state machine: about 120 KiB in a debug build,
// with a poll frame of about 770 KiB. Held by value, each async caller above it
// copied that state onto its own poll frame again, which overflowed the
// default 2 MiB test thread (no recursion is involved). One heap allocation
// here keeps every caller's share to a pointer.
async fn exercise_replacement_with_av_transfer(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
    av: bool,
    activation_audit: ActivationAudit,
    transfer_video: bool,
) {
    Box::pin(replacement_with_av_transfer_body(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        mcp,
        selected_case,
        candidate_target,
        av,
        activation_audit,
        transfer_video,
    ))
    .await;
}
async fn replacement_with_av_transfer_body(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
    av: bool,
    activation_audit: ActivationAudit,
    transfer_video: bool,
) {
    let activation_barrier_audit = matches!(activation_audit, ActivationAudit::RevokeBeforeReady);
    if candidate_target {
        assert!(
            allocate
                && start_media
                && movement
                && !deferred_projection
                && selected_case == Some((false, false, false))
        );
    }
    let cases = if deferred_projection {
        vec![(false, false, false)]
    } else if movement {
        vec![
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ]
    } else if reject_answer {
        vec![(false, false, false)]
    } else if allocate {
        vec![
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ]
    } else {
        vec![
            (false, false, false),
            (true, false, false),
            (false, true, false),
        ]
    };
    if let Some(case) = selected_case {
        assert!(cases.contains(&case));
    }
    for (observer, revoke_endpoint, revoke_target_key) in cases
        .into_iter()
        .filter(|case| selected_case.is_none_or(|selected| *case == selected))
    {
        #[cfg(feature = "test-support")]
        let mut continuation_owners = Vec::new();
        #[cfg(feature = "test-support")]
        let data_running = if activation_audit.data_observer() {
            Some(activation::data_observer::setup().await)
        } else {
            None
        };
        #[cfg(not(feature = "test-support"))]
        let data_running: Option<codecs::Running> = None;
        #[cfg(feature = "test-support")]
        let cadence_running = if matches!(
            activation_audit,
            ActivationAudit::PreparationCadence(
                decoded_readiness::cadence::Case::OpusEmission
                    | decoded_readiness::cadence::Case::OpusContiguous
            )
        ) {
            Some(codecs::setup_with_opus_session_for_preparation().await)
        } else {
            None
        };
        #[cfg(not(feature = "test-support"))]
        let cadence_running: Option<codecs::Running> = None;
        let (running, source_video_handle) = if let Some(running) = data_running {
            (running, None)
        } else if let Some(running) = cadence_running {
            (running, None)
        } else if av {
            let (running, handle) = av::setup().await;
            (running, Some(handle))
        } else {
            (
                if let Some(algorithm) = sdk_algorithm {
                    codecs::setup_started(
                        if mcp {
                            Fixture::with_native_mcp(algorithm, 16).await
                        } else {
                            Fixture::with_native_end_scope(algorithm, 16).await
                        },
                        (),
                        "codec-target-offer",
                        "codec-source-offer",
                    )
                    .await
                    .0
                } else {
                    codecs::setup().await
                },
                None,
            )
        };
        let codecs::Running {
            f,
            mut clients,
            cid,
            sh,
            th,
        } = running;
        let retained_video = if transfer_video {
            assert!(av && movement && !candidate_target && !observer);
            Some(
                av::transfer::select_original(&f, &mut clients, &cid, source_video_handle.unwrap())
                    .await,
            )
        } else {
            None
        };
        let room = clients[1]
            .list_conversations(Default::default())
            .await
            .unwrap()
            .conversations
            .into_iter()
            .find(|r| r.id == cid)
            .unwrap();
        let owner = room
            .participants
            .iter()
            .find(|p| p.identity_id == f.client.identity_id)
            .unwrap()
            .participant_id
            .clone();
        let remote = room
            .participants
            .iter()
            .find(|p| p.identity_id == f.peer.identity_id)
            .unwrap()
            .participant_id
            .clone();
        if observer {
            clients[1]
                .session_command(Request {
                    operation_id: "replacement-source-observer".into(),
                    conversation_id: cid.clone(),
                    session_id: "native-session".into(),
                    by_participant: None,
                    expected_revision: Some(revision(&f)),
                    action: Action::Role {
                        participant_id: owner.clone(),
                        role: "observer".into(),
                    },
                })
                .await
                .unwrap();
        }
        let mut target_scope = Scope::collaboration(vec!["*".into()]);
        if movement {
            target_scope.operations.push("stream.subscribe".into());
        }
        #[cfg(feature = "test-support")]
        let target_expiry = if matches!(
            activation_audit,
            ActivationAudit::Continuation(activation::continuation::Case::Expire)
        ) {
            // The actual original grant must expire while the unchanged
            // thirty-second preparation reservation still holds projection.
            chrono::Utc::now().timestamp() + 30
        } else {
            chrono::Utc::now().timestamp() + 600
        };
        #[cfg(not(feature = "test-support"))]
        let target_expiry = chrono::Utc::now().timestamp() + 600;
        let target = crate::canonical_native_connections::identities::party_with_scope_until(
            &f,
            &f.client.identity_id,
            281,
            if activation_audit.data_observer() {
                vec!["audio".into(), "data".into()]
            } else if av {
                vec!["audio".into(), "video".into()]
            } else {
                vec!["audio".into()]
            },
            target_scope,
            target_expiry,
        );
        let endpoint: String = rusqlite::Connection::open(&f.config.database)
            .unwrap()
            .query_row(
                "SELECT id FROM endpoints WHERE device_id=?1",
                [&target.device_id],
                |r| r.get(0),
            )
            .unwrap();
        let primary = clients.pop().unwrap();
        let other = clients.pop().unwrap();
        let make = |client, identity, participant, id: &str, handle| Peer {
            client,
            config: None,
            identity,
            participant,
            id: id.into(),
            handle,
            clock: tokio::time::Instant::now(),
            sequence: 1,
            live: true,
        };
        let mut peers = vec![
            make(
                other,
                f.peer.identity_id.clone(),
                remote,
                "codec-source",
                sh,
            ),
            make(
                primary,
                f.client.identity_id.clone(),
                owner.clone(),
                "codec-target",
                th,
            ),
        ];
        if let Some((_, old_receiver)) = retained_video {
            // The positive VP8 prerequisite sends a finite 29-frame burst but
            // returns after assembling its first frame. Drain only its known
            // old video handle before the shared strict audio-only probe.
            av::drain_exercised_video(&mut peers[1], old_receiver).await;
        }
        probe(&mut peers, 0, &[1], "replace-before-prepare-remote").await;
        probe(
            &mut peers,
            1,
            if observer { &[] } else { &[0] },
            "replace-before-prepare-source",
        )
        .await;
        // Provision the controller before the unanswered native invocation holds
        // its current identity/conversation readers.
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(["connection.replace".into(), "operation.cancel".into()]);
        let mut key = f
            .server
            .store
            .issue(
                &f.client.identity_id,
                scope.clone(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut cfg = canonical_http_config(&f);
        cfg.credential = key.token.clone();
        let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
        let sdk_config = (sdk_algorithm.is_some() && !mcp)
            .then(|| super::super::sdk_controls::controller_config(&f, &key.token, 921));
        // Only the real signed target's pending offer supplies candidate metadata.
        // Keep its parameter callback unanswered: it proves neither media nor an
        // owned replacement ticket. The new operation must acquire both itself.
        let candidate_id = "node-explicit-preparing-candidate";
        let mut original_candidate = None;
        let mut preparing_target = if candidate_target {
            let mut client = CanonicalClient::open(target.clone()).await.unwrap();
            let request_id = client.send_value("connection.offer",json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":"candidate-provisional-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}),CommandScope {conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:Some(candidate_id.into()),operation_id:Some("node-candidate-initial-offer".into()),expected_revision:Some(0)}).await.unwrap();
            let answer = client.receive_control().await.unwrap();
            assert_eq!(answer.kind(), "connection.answer");
            assert_eq!(answer.original()["in_reply_to"], request_id);
            let parameters = client.receive_control().await.unwrap();
            assert_eq!(parameters.kind(), "connection.offer");
            assert_eq!(
                parameters.scope(connect_client::canonical::Scope::Connection),
                Some(candidate_id)
            );
            let database = rusqlite::Connection::open(&f.config.database).unwrap();
            let original:(String,String)=database.query_row("SELECT root.record_id,mapping.runtime_connection_id FROM connections c JOIN connection_offers mapping ON mapping.connection_id=c.id JOIN operations root ON root.connection_id=c.id AND root.operation_id=mapping.operation_id JOIN native_offer_operations original ON original.operation_record_id=root.record_id JOIN operation_effects effect ON effect.id=original.effect_id WHERE c.id=?1 AND c.session_id='native-session' AND c.participant_id=?2 AND c.endpoint_id=?3 AND c.state='preparing' AND c.generation=1 AND c.observed_runtime_id IS NULL AND c.readiness_json IS NULL AND original.effect_started=1 AND original.generation=c.generation AND original.attempt_runtime=?4 AND root.state='preparing' AND root.lease_owner=original.attempt_id AND effect.state='submitting' AND effect.attempt=1",rusqlite::params![candidate_id,owner,endpoint,f.server.store.runtime_epoch()],|row|Ok((row.get(0)?,row.get(1)?))).unwrap();
            original_candidate = Some((original.0, original.1, request_id));
            drop(database);
            Some(client)
        } else {
            None
        };
        let baseline = f.server.service.canonical_runtime_snapshot().unwrap();
        // E-e: the plan's source_role was the moving participant's role when
        // the replace was planned; read that role before submitting.
        let source_role: String = rusqlite::Connection::open(&f.config.database)
            .unwrap()
            .query_row(
                "SELECT role FROM session_participants WHERE session_id='native-session' AND participant_id=?1",
                [&owner],
                |r| r.get(0),
            )
            .unwrap();
        let command = TransitionCommand {
            operation_id: "actual-managed-replacement".into(),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            connection_id: Some("codec-target".into()),
            expected_revision: revision(&f),
            intent: TransitionIntent::Replace {
                endpoint_id: (!candidate_target).then(|| endpoint.clone()),
                candidate_connid: candidate_target.then(|| candidate_id.to_owned()),
                retained_connid: "codec-source".into(),
                video: transfer_video.then(av::transfer::intent),
            },
            payload_extensions: Default::default(),
        };
        #[cfg(feature = "test-support")]
        let final_control_probe = if matches!(
            activation_audit,
            ActivationAudit::FinalControl(_)
                | ActivationAudit::SuccessorOriginal
                | ActivationAudit::SuccessorNegative(_)
        ) {
            Some(f.server.service.arm_canonical_preparation_custody_probe_for_test(
                &command.operation_id,if matches!(activation_audit,ActivationAudit::FinalControl(final_control::Case::PostPanic)) {connect_service::canonical_media_projection_fixture::PreparationCustodyPhase::ManagedPostPanic}else{connect_service::canonical_media_projection_fixture::PreparationCustodyPhase::ManagedFinalPrepared}).unwrap())
        } else {
            None
        };
        let mcp_probe = if mcp {
            Some(crate::canonical_mcp::TransitionProbe::submit(&f, &command, &key.token).await)
        } else {
            None
        };
        let sdk_probe = if let Some(config) = sdk_config {
            Some(super::sdk_movements::replacement(&f, &command, config).await)
        } else {
            None
        };
        let public_root = if sdk_probe.is_some() || mcp_probe.is_some() {
            controller
                .operation_get(
                    &command.operation_id,
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some(command.session_id.clone()),
                        connection_id: command.connection_id.clone(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
        } else {
            controller.transition(command.clone()).await.unwrap()
        };
        let prepared = wait_prepared(&f, &key.id, &command.operation_id).await;
        let original_cutoff = decoded_readiness::original_cutoff(&prepared);
        assert_eq!(prepared.state, OperationState::Preparing);
        assert!(prepared.result.is_none());
        // E-e: was 1 (+1 candidate retirement) Store effect at attempt 1.
        let prepared_view = inspect(&f, &key.id, &command.operation_id).await;
        assert_phases_once(&prepared_view, &native_phases(candidate_target, "Prepared"));
        if let Some(probe) = &mcp_probe {
            probe.replay().await;
        } else {
            controller.transition(command.clone()).await.unwrap();
        }
        assert_eq!(
            effects_of(&inspect(&f, &key.id, &command.operation_id).await),
            effects_of(&prepared_view)
        );
        let current = f.server.service.canonical_runtime_snapshot().unwrap();
        assert_eq!(current.replacement_preparations, 1);
        let before = sdk_probe.as_ref().map(|p| p.baseline).unwrap_or((
            baseline.connections,
            baseline.physical_peers,
            baseline.live_sessions,
        ));
        assert_eq!(
            current.connections,
            before.0 - usize::from(candidate_target)
        );
        assert_eq!(current.physical_peers, before.1);
        assert_eq!(current.live_sessions, before.2);
        let c = rusqlite::Connection::open(&f.config.database).unwrap();
        // E-e: the plan and the prepare observation are owner memory. The
        // media path reports Prepared only for the expected preparation; a
        // mismatch aborts it instead.
        let planned = prepared_view.owner.as_ref().unwrap();
        assert!(planned.prepared, "{prepared_view:?}");
        assert_eq!(phase_count(&prepared_view, "PreparationAborted"), 0);
        let planned = planned
            .candidate
            .clone()
            .unwrap_or_else(|| panic!("owner names no candidate: {prepared_view:?}"));
        assert_eq!(planned.generation, 2);
        let candidate = planned.connection_id.as_str();
        let exists: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM connections WHERE id=?1)",
                [candidate],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(exists, candidate_target);
        if candidate_target {
            assert_eq!(candidate, candidate_id);
            let (original_record, old_runtime, _) = original_candidate.as_ref().unwrap();
            assert_ne!(planned.runtime_connection_id, old_runtime.as_str());
            // E-e: the claim and its confirmed retirement were Store rows;
            // they are the owner's CandidateClaimed and CandidateRetired
            // phases, taken once. The retired connection itself is unchanged.
            assert_eq!(phase_count(&prepared_view, "CandidateClaimed"), 1);
            assert_eq!(phase_count(&prepared_view, "CandidateRetired"), 1);
            let retired:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM connections v JOIN connection_offers mapping ON mapping.connection_id=v.id JOIN operations original ON original.record_id=?1 WHERE v.id=?3 AND v.state='retired' AND v.generation=2 AND v.observed_runtime_id IS NULL AND v.readiness_json IS NULL AND mapping.runtime_connection_id=?2 AND original.state='failed')",rusqlite::params![original_record,old_runtime,candidate],|row|row.get(0)).unwrap();
            assert!(retired);
        }
        drop(c);
        if let Some((_, _, original_request)) = &original_candidate {
            // Retirement ends the still-unanswered original exchange. Consume
            // and verify its own terminal reply before expecting the fresh
            // replacement exchange on this same authenticated physical peer.
            let ended = tokio::time::timeout(
                Duration::from_secs(4),
                preparing_target.as_mut().unwrap().receive_control(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(ended.kind(), "error");
            for (field, expected) in [
                ("in_reply_to", original_request.as_str()),
                ("operation_id", "node-candidate-initial-offer"),
                ("cid", cid.as_str()),
                ("sid", "native-session"),
                ("connid", candidate_id),
            ] {
                assert_eq!(ended.original()[field], expected);
            }
            assert_eq!(ended.original()["payload"]["code"], 400);
            assert_eq!(ended.original()["payload"]["reason"], "operation_rejected");
        }
        // Real ticket ownership retains no idle Store grant. A bounded writer
        // may temporarily deny fresh polling without destroying the ticket.
        let until = tokio::time::Instant::now() + Duration::from_secs(2);
        let writer =
            loop {
                match f.server.store.try_acquire_authority(&[
                    connect_store::AuthorityScope::identity(
                        &f.client.identity_id,
                        connect_store::AuthorityMode::Write,
                    )
                    .unwrap(),
                ]) {
                    Ok(w) => break w,
                    Err(_) => {
                        assert!(tokio::time::Instant::now() < until);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            };
        tokio::time::sleep(Duration::from_millis(250)).await;
        drop(writer);
        assert_eq!(
            f.server
                .service
                .canonical_runtime_snapshot()
                .unwrap()
                .replacement_preparations,
            1
        );
        let mut replacement_handle = None;
        let mut decoded_preparation = None;
        let mut original_video_sequence = 40u16;
        let mut replacement_video_handle = None;
        let mut replacement_incoming_video_handle = None;
        let mut allocated_target = if allocate {
            let mut client = if let Some(client) = preparing_target.take() {
                client
            } else {
                CanonicalClient::open(target.clone()).await.unwrap()
            };
            let mut offer = json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":"replacement-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id}});
            #[cfg(feature = "test-support")]
            if let ActivationAudit::PreparationCadence(case) = activation_audit {
                case.configure_offer(&mut offer);
            }
            if av {
                offer["capabilities"] = av_capabilities();
                offer["streams_offered"].as_array_mut().unwrap().push(json!({"id":"replacement-camera","kind":"video","direction":if transfer_video {"sendonly"} else {"sendrecv"},"codec_preferences":["vp8"]}));
                if transfer_video {
                    offer["streams_offered"].as_array_mut().unwrap().push(json!({"id":"replacement-incoming-camera","kind":"video","direction":"recvonly","codec_preferences":["vp8"]}));
                }
            }
            #[cfg(feature = "test-support")]
            if activation_audit.data_observer() {
                offer["capabilities"] = activation::data_observer::capabilities();
                offer["streams_offered"].as_array_mut().unwrap().push(json!({"id":"replacement-data","kind":"data","direction":"sendrecv","codec_preferences":["json"]}));
            }
            let offer_scope = CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some(candidate.into()),
                operation_id: Some(command.operation_id.clone()),
                expected_revision: Some(0),
            };
            client
                .allocate_native_replacement_target(
                    &command,
                    &public_root,
                    serde_json::from_value(offer.clone()).unwrap(),
                )
                .await
                .unwrap();
            let allocated = status(&f, &key.id, &command.operation_id).await;
            assert_eq!(allocated.state, OperationState::Preparing);
            // E-e: was 2 (+1) Store effects, all confirmed at attempt 1.
            let allocated_view = inspect(&f, &key.id, &command.operation_id).await;
            assert_phases_once(&allocated_view, &native_phases(candidate_target, "Allocated"));
            assert!(allocated.result.is_none());
            client
                .request_value("connection.offer", offer.clone(), offer_scope.clone())
                .await
                .unwrap()
                .ack()
                .unwrap();
            assert_eq!(
                effects_of(&inspect(&f, &key.id, &command.operation_id).await),
                effects_of(&allocated_view)
            );
            let mut wrong = offer.clone();
            wrong["streams_offered"][0]["direction"] = json!("sendonly");
            assert!(client
                .request_value("connection.offer", wrong, offer_scope.clone())
                .await
                .unwrap()
                .ack()
                .is_err());
            let mut other = CanonicalClient::open(target.clone()).await.unwrap();
            assert!(other
                .request_value("connection.offer", offer.clone(), offer_scope.clone())
                .await
                .unwrap()
                .ack()
                .is_err());
            other.shutdown().await.unwrap();
            let snapshot = f.server.service.canonical_runtime_snapshot().unwrap();
            assert_eq!(
                snapshot.connections,
                baseline.connections + 1 - usize::from(candidate_target)
            );
            assert_eq!(snapshot.live_sessions, baseline.live_sessions);
            assert_eq!(snapshot.replacement_preparations, 1);
            let c = rusqlite::Connection::open(&f.config.database).unwrap();
            // E-e: the allocate observation is owner memory: the planned
            // candidate at generation 2, allocated.
            let captured = allocated_view.owner.as_ref().unwrap().candidate.clone();
            assert_eq!(captured.as_ref().map(|c| &c.runtime_connection_id), Some(&planned.runtime_connection_id));
            assert_eq!(captured.as_ref().map(|c| c.generation), Some(2));
            assert_eq!(phase_count(&allocated_view, "Allocated"), 1);
            assert_eq!(
                c.query_row("SELECT COUNT(*) FROM connections", [], |r| r
                    .get::<_, u64>(0))
                    .unwrap(),
                2 + u64::from(candidate_target)
            );
            drop(c);
            if start_media {
                let (request_id, scope) = if reject_answer {
                    // Deliberately malformed parameters are a signed server
                    // negative. Do not bypass/relax the safe typed answer API.
                    let mut media = offer.clone();
                    media["replacement_preparation"]["profile"] =
                        json!("connect-replacement-media-v1");
                    let id = client
                        .send_value("connection.offer", media, offer_scope.clone())
                        .await
                        .unwrap();
                    (id, offer_scope.clone())
                } else {
                    client
                        .begin_native_replacement_media(
                            &command,
                            &public_root,
                            serde_json::from_value(offer.clone()).unwrap(),
                        )
                        .await
                        .unwrap()
                };
                let answer = client.receive_control().await.unwrap();
                assert_eq!(
                    answer.kind(),
                    "connection.answer",
                    "{:?}",
                    answer.original()
                );
                assert_eq!(answer.original()["in_reply_to"], request_id);
                if !reject_answer {
                    replacement_handle = Some(if av || activation_audit.data_observer() {
                        av::stream_handle(&answer, "replacement-voice")
                    } else {
                        handle(&answer)
                    });
                    if av {
                        replacement_video_handle =
                            Some(av::stream_handle(&answer, "replacement-camera"));
                        if transfer_video {
                            replacement_incoming_video_handle =
                                Some(av::stream_handle(&answer, "replacement-incoming-camera"));
                        }
                    }
                }
                if activation_audit.data_observer() {
                    assert!(av::stream_handle(&answer, "replacement-data") > 0);
                }
                let callback = client.receive_control().await.unwrap();
                assert_eq!(
                    callback.kind(),
                    "connection.offer",
                    "{:?}",
                    callback.original()
                );
                #[cfg(feature = "test-support")]
                {
                    // This actual signed target has received its native offer
                    // and deliberately has not answered it. Waiting for that
                    // peer must not retain the global role coordinator needed
                    // by an unrelated Session's preparation or projection.
                    let roles = tokio::time::timeout(
                        Duration::from_secs(1),
                        f.server.service.hold_canonical_roles_for_test(&command.session_id),
                    )
                    .await
                    .expect("pending native negotiation held the global role coordinator")
                    .unwrap();
                    drop(roles);
                    assert_eq!(
                        status(&f, &key.id, &command.operation_id).await.state,
                        OperationState::Preparing,
                    );
                }
                if reject_answer {
                    let payload = &callback.original()["payload"];
                    let streams = payload["substrate_setup"]["streams"].as_array().unwrap().iter()
                        .map(|v| json!({"id":v["strm_id"],"kind":v["kind"],"direction":match v["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":v["codec"]})).collect::<Vec<_>>();
                    let mut response = json!({"by_participant":payload["by_participant"],"substrate":"quic","capabilities":offer["capabilities"],"streams_answered":streams,"substrate_setup":payload["substrate_setup"]});
                    response["substrate_setup"]["revision"] = json!(999);
                    client
                        .answer_connection_offer(
                            &callback,
                            serde_json::from_value(response).unwrap(),
                            &scope,
                        )
                        .await
                        .unwrap();
                } else {
                    decoded_preparation = Some(
                        decoded_readiness::answer(&mut client, &callback, &scope, original_cutoff)
                            .await,
                    );
                }
                if reject_answer {
                    stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
                } else {
                    // The offer was answered during negotiation; it has no invented
                    // final ACK/connection.ready. Resource capture remains preparing
                    // and is observed through the original operation status.
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                    let started = loop {
                        let current = status(&f, &key.id, &command.operation_id).await;
                        // E-e: was 5 (+1) confirmed Store effects.
                        if phase_count(&inspect(&f, &key.id, &command.operation_id).await, "Started") > 0 {
                            break current;
                        }
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "Replacement resource capture did not settle: {current:?}"
                        );
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    };
                    assert_eq!(started.state, OperationState::Preparing);
                    assert!(started.result.is_none());
                    let started_view = inspect(&f, &key.id, &command.operation_id).await;
                    assert_phases_once(&started_view, &native_phases(candidate_target, "Started"));
                    // E-e: the start observation is owner memory. Generation
                    // 2 is the owner's candidate; media not ready means the
                    // owner has not left Preparing.
                    let held = started_view.owner.as_ref().unwrap();
                    assert_eq!(held.candidate.as_ref().map(|c| c.generation), Some(2));
                    assert_eq!(held.receipt.as_deref(), Some("Preparing"));
                    // E-e: stream_revision 2 is the revision the server's
                    // signed public start offer carried (public client).
                    assert_eq!(decoded_preparation.as_ref().unwrap().stream_revision(), 2);
                    // E-e: prepared_muted: the started candidate's own audio
                    // reaches no participant before activation (public media).
                    peers.push(Peer {
                        client,
                        config: None,
                        identity: f.client.identity_id.clone(),
                        participant: owner.clone(),
                        id: candidate.to_owned(),
                        handle: replacement_handle.unwrap(),
                        clock: tokio::time::Instant::now(),
                        sequence: 1,
                        live: true,
                    });
                    let muted = peers.len() - 1;
                    probe(&mut peers, muted, &[], "replace-prepared-candidate-muted").await;
                    client = peers.pop().unwrap().client;
                    let mut replay = offer.clone();
                    replay["replacement_preparation"]["profile"] =
                        json!("connect-replacement-media-v1");
                    start_replay::acknowledge_confirmed_start(
                        &mut client,
                        replay,
                        scope,
                        original_cutoff,
                    )
                    .await
                    .unwrap();
                    assert_eq!(
                        effects_of(&inspect(&f, &key.id, &command.operation_id).await),
                        effects_of(&started_view)
                    );
                }
            }
            Some(client)
        } else {
            None
        };
        probe(
            &mut peers,
            0,
            &[1],
            "replace-real-preparation-retains-remote-audio",
        )
        .await;
        probe(
            &mut peers,
            1,
            if observer { &[] } else { &[0] },
            "replace-real-preparation-retains-source-role",
        )
        .await;
        #[cfg(feature = "test-support")]
        if let ActivationAudit::PreparationCadence(case) = activation_audit {
            assert!(allocate && start_media && !reject_answer && !movement);
            assert!(!observer && !revoke_endpoint && !revoke_target_key && !av);
            // Both marked original routes above remain live. This audit decodes
            // the separately owned private source, never an echoed old call.
            decoded_readiness::cadence::observe_and_join(
                f,
                allocated_target.take().unwrap(),
                decoded_preparation.take().unwrap(),
                peers,
                controller,
                command,
                key,
                case,
            )
            .await;
            continue;
        }
        if movement {
            let handle = replacement_handle.unwrap();
            let client = allocated_target.take().unwrap();
            peers.push(Peer {
                client,
                config: None,
                identity: f.client.identity_id.clone(),
                participant: owner.clone(),
                id: "provisional-replacement".into(),
                handle,
                clock: tokio::time::Instant::now(),
                sequence: 1,
                live: true,
            });
            if deferred_projection {
                rusqlite::Connection::open(&f.config.database).unwrap().execute_batch("CREATE TRIGGER fixture_projection_block BEFORE INSERT ON native_replacement_lifetimes BEGIN SELECT RAISE(ABORT,'isolated projection failure'); END;").unwrap();
            }
            #[cfg(feature = "test-support")]
            let lifecycle_registry_probe =
                if matches!(activation_audit, ActivationAudit::LifecycleRegistryBusy) {
                    assert!(!deferred_projection && !candidate_target && !observer);
                    Some(
                        f.server
                            .service
                            .arm_canonical_held_registry_probe_for_test(&format!(
                                "lifecycle:{}",
                                command.operation_id
                            ))
                            .unwrap(),
                    )
                } else {
                    None
                };
            #[cfg(feature = "test-support")]
            let route_enrollment_audit =
                if let ActivationAudit::RouteEnrollment(boundary) = activation_audit {
                    let record = status(&f, &key.id, &command.operation_id).await;
                    Some((
                        boundary,
                        f.server
                            .service
                            .pause_canonical_route_enrollment_for_test(&record.record_id, boundary)
                            .unwrap(),
                    ))
                } else {
                    None
                };
            #[cfg(feature = "test-support")]
            let continuation_audit = if let ActivationAudit::Continuation(case) = activation_audit {
                assert!(!deferred_projection && !candidate_target && !observer);
                let record = status(&f, &key.id, &command.operation_id).await;
                let service = &f.server.service;
                let pause = if matches!(case, activation::continuation::Case::OrdinaryAlias | activation::continuation::Case::Writer | activation::continuation::Case::Revoke) {
                    service
                        .pause_canonical_replacement_ordinary_promotion_for_test(&record.record_id)
                } else {
                    service.pause_canonical_replacement_projection_for_test(&record.record_id)
                };
                Some((case, pause.unwrap()))
            } else {
                None
            };
            #[cfg(feature = "test-support")]
            let fault_audit = if matches!(
                activation_audit,
                ActivationAudit::RefuseBeforeCore
                    | ActivationAudit::RetireAtPublication
                    | ActivationAudit::RetireDuringPublication
                    | ActivationAudit::RefuseDataObserver
            ) {
                assert!(!deferred_projection && !candidate_target && !observer);
                let record = status(&f, &key.id, &command.operation_id).await;
                let armed = if matches!(activation_audit, ActivationAudit::RefuseBeforeCore) {
                    f.server
                        .service
                        .refuse_canonical_replacement_adoption_once_for_test(&record.record_id)
                        .unwrap()
                } else if matches!(activation_audit, ActivationAudit::RefuseDataObserver) {
                    f.server
                        .service
                        .refuse_canonical_replacement_data_observer_once_for_test(&record.record_id)
                        .unwrap()
                } else if matches!(activation_audit, ActivationAudit::RetireDuringPublication) {
                    activation::publication::arm_during(
                        &f,
                        &record.record_id,
                        &inspect(&f, &key.id, &command.operation_id).await,
                    )
                } else {
                    activation::publication::arm(
                        &f,
                        &record.record_id,
                        &inspect(&f, &key.id, &command.operation_id).await,
                    )
                };
                Some((armed, activation::pre_core::original_bindings(&f)))
            } else {
                None
            };
            let (_frozen_decoded_ready, mut preparation_video_tail) = {
                let (retained, rest) = peers.split_at_mut(1);
                let retained = &mut retained[0];
                let publisher = transfer_video.then(|| decoded_readiness::VideoSource {
                    client: &retained.client,
                    handle: source_video_handle.unwrap(),
                    next_sequence: &mut original_video_sequence,
                });
                let decoding = decoded_preparation.take().unwrap();
                decoded_readiness::while_retained_audio(
                    &retained.client,
                    retained.handle,
                    &mut retained.sequence,
                    retained.clock,
                    original_cutoff,
                    decoded_readiness::confirm_with_video_tail(
                        &mut rest[1],
                        decoding,
                        publisher,
                        &mut controller,
                        &command,
                        &prepared,
                    ),
                )
                .await
            };
            #[cfg(feature = "test-support")]
            if let ActivationAudit::SuccessorNegative(case) = activation_audit {
                let evidence = successor_first::negatives::verify(
                    &f,
                    &key.id,
                    &command,
                    planned.runtime_connection_id.as_str(),
                    &mut peers,
                    &mut controller,
                    final_control_probe.as_ref().unwrap(),
                    case,
                )
                .await;
                // SAME all-original-owner cleanup as the positive packet audit.
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                evidence
                    .expect("negative successor evidence only qualifies after original joins")
                    .validate();
                continue;
            }
            #[cfg(feature = "test-support")]
            if matches!(activation_audit, ActivationAudit::SuccessorOriginal) {
                let evidence = successor_first::verify(
                    &f,
                    &key.id,
                    &command,
                    planned.runtime_connection_id.as_str(),
                    &mut peers,
                    final_control_probe.as_ref().unwrap(),
                )
                .await;
                // Release is unconditional inside verify, including Result errors.
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                evidence.expect("actual signed/native reserved successor must qualify only after all original joins").validate();
                continue;
            }
            #[cfg(feature = "test-support")]
            let mut final_control_observation = None;
            #[cfg(feature = "test-support")]
            if let ActivationAudit::FinalControl(case) = activation_audit {
                let probe = final_control_probe.as_ref().unwrap();
                let observed = final_control::verify(
                    &f,
                    &key.id,
                    &command,
                    planned.runtime_connection_id.as_str(),
                    &mut peers,
                    probe,
                    case,
                )
                .await;
                if observed.negative {
                    for peer in peers {
                        let _ = peer.client.shutdown().await;
                    }
                    wait_slots(&f, 0).await;
                    let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                    let shutdown = f.server.shutdown().await;
                    if matches!(
                        case,
                        final_control::Case::PostPanic | final_control::Case::BeginFault
                    ) {
                        assert_eq!(shutdown.unwrap_err().to_string(),"Canonical shutdown failed: canonical runtime retirement; public Session failure: None","actual Service panic/unsettled publication or begin uncertainty must remain a failed drain");
                    } else {
                        shutdown.unwrap();
                    }
                    super::sdk_movements::shutdown_joined(movement_controller);
                    continue;
                }
                final_control_observation = Some(observed);
            }
            #[cfg(feature = "test-support")]
            if let Some((armed, original_bindings)) = fault_audit {
                if matches!(activation_audit, ActivationAudit::RefuseBeforeCore) {
                    activation::pre_core::verify(
                        &f,
                        &key.id,
                        &command,
                        candidate,
                        &mut controller,
                        &mut peers,
                        armed,
                        original_bindings,
                    )
                    .await;
                } else if matches!(activation_audit, ActivationAudit::RetireDuringPublication) {
                    activation::publication::verify_during(
                        &f,
                        &key.id,
                        &command,
                        candidate,
                        &mut controller,
                        &mut peers,
                        armed,
                        original_bindings,
                    )
                    .await;
                } else {
                    activation::publication::verify(
                        &f,
                        &key.id,
                        &command,
                        candidate,
                        &mut controller,
                        &mut peers,
                        armed,
                        original_bindings,
                    )
                    .await;
                }
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                continue;
            }

            #[cfg(feature = "test-support")]
            if let Some((boundary, pause)) = route_enrollment_audit {
                let (first, misses, roles_available, prepared_dormant_descriptor, owners) =
                    activation::route_enrollment::paused(
                        &f, &key.id, &command, &mut peers, boundary, pause,
                    )
                    .await;
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                activation::continuation::owners_joined(&owners);
                // Desired continuity assertion follows all original joins.
                eprintln!(
                    "G6_ROUTE_ENROLLMENT_JOINED {:?}",
                    (boundary, &first, misses, roles_available)
                );
                if boundary == activation::route_enrollment::Boundary::PreparedPending {
                    assert!(prepared_dormant_descriptor,
                        "actual prepared pending unary descriptor must originate in dormant registration and admit before generic prepare");
                }
                assert!(
                    first == "admitted" || misses > 0,
                    "unqualified OLD refusal without actual lazy miss"
                );
                assert_eq!(
                    first, "admitted",
                    "first fresh {boundary:?} packet: {first}"
                );
                assert_eq!(misses, 0, "first fresh packet performed lazy registration");
                assert!(
                    roles_available,
                    "route preparation retained role coordinator"
                );
                continue;
            }
            #[cfg(feature = "test-support")]
            if let Some((case, pause)) = continuation_audit {
                let (stopped, owners) = activation::continuation::paused(
                    &f,
                    &cid,
                    candidate,
                    &key.id,
                    &target.credential,
                    &command,
                    &mut peers,
                    case,
                    transfer_video.then(|| {
                        (
                            source_video_handle.unwrap(),
                            replacement_video_handle.unwrap(),
                            retained_video.unwrap().0,
                            replacement_incoming_video_handle.unwrap(),
                        )
                    }),
                    &mut original_video_sequence,
                    pause,
                    preparation_video_tail.as_mut(),
                )
                .await;
                continuation_owners = owners;
                if stopped {
                    for peer in peers {
                        let _ = peer.client.shutdown().await;
                    }
                    wait_slots(&f, 0).await;
                    let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                    f.server.shutdown().await.unwrap();
                    super::sdk_movements::shutdown_joined(movement_controller);
                    activation::continuation::owners_joined(&continuation_owners);
                    continue;
                }
            }

            if deferred_projection {
                let until = tokio::time::Instant::now() + Duration::from_secs(5);
                let captured_effects = loop {
                    let r = status(&f, &key.id, &command.operation_id).await;
                    // E-e: the confirmed commit effect is the owner's
                    // Committed phase.
                    let view = inspect(&f, &key.id, &command.operation_id).await;
                    if phase_count(&view, "Committed") > 0 {
                        assert_eq!(r.state, OperationState::Preparing);
                        assert!(r.result.is_none());
                        if activation_barrier_audit {
                            activation::unpublished(&f, candidate, &r.record_id);
                        }
                        break view;
                    }
                    assert!(
                        tokio::time::Instant::now() < until,
                        "Known movement was not captured: {r:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                if activation_barrier_audit {
                    activation::crash::pause_after_capture(&f, candidate, &command, &key.token)
                        .await;
                }
                let admin = f.server.store.authenticate(&f.admin).unwrap();
                let credential = f
                    .server
                    .store
                    .authenticate(&target.credential)
                    .unwrap()
                    .credential_id;
                // This synchronous authority wait must not park the Tokio
                // thread whose pending native IO owns the reader being drained.
                let store = f.server.store.clone();
                tokio::task::spawn_blocking(move || store.revoke(&admin, &credential))
                    .await
                    .unwrap()
                    .unwrap();
                rusqlite::Connection::open(&f.config.database)
                    .unwrap()
                    .execute_batch("DROP TRIGGER fixture_projection_block")
                    .unwrap();
                let until = tokio::time::Instant::now() + Duration::from_secs(10);
                loop {
                    let r = status(&f, &key.id, &command.operation_id).await;
                    if r.state == OperationState::Completed {
                        // E-e: was 7 (+1) confirmed Store effects at attempt 1.
                        let view = inspect(&f, &key.id, &command.operation_id).await;
                        assert_cut_once(&view, &native_phases(candidate_target, "Committed"), "completed");
                        if activation_barrier_audit {
                            // Recovery added no step after the capture.
                            assert_eq!(
                                view.owner.as_ref().map(|o| &o.phases),
                                captured_effects.owner.as_ref().map(|o| &o.phases)
                            );
                            assert_eq!(view.durable_effects.len(), captured_effects.durable_effects.len());
                            activation::stopped_without_ready(&f, candidate, &r);
                        }
                        break;
                    }
                    assert!(
                        tokio::time::Instant::now() < until,
                        "Captured movement projection did not recover: {r:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                if let Some(probe) = sdk_probe {
                    let value = status(&f, &key.id, &command.operation_id)
                        .await
                        .result
                        .unwrap();
                    super::sdk_movements::replacement_completed(&f, probe, &command, &value).await;
                }
                wait_slots(&f, 1).await;
                let until = tokio::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let c = rusqlite::Connection::open(&f.config.database).unwrap();
                    let retired:bool=c.query_row("SELECT c.state='retired' AND l.retired=1 FROM connections c JOIN native_connection_lifetimes l ON l.connection_id=c.id WHERE c.id=?1",[candidate],|r|r.get(0)).unwrap();
                    drop(c);
                    if retired {
                        break;
                    }
                    assert!(
                        tokio::time::Instant::now() < until,
                        "Revoked target remained after captured commit"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                peers[1].live = false;
                peers[2].live = false;
                probe(
                    &mut peers,
                    0,
                    &[],
                    "replace-known-commit-key-loss-during-projection-preserves-retained",
                )
                .await;
                controller.transition(command.clone()).await.unwrap();
                // E-e: was 7 Store effects after the replay.
                assert_cut_once(
                    &inspect(&f, &key.id, &command.operation_id).await,
                    &native_phases(false, "Committed"),
                    "completed",
                );
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                eprintln!(
                    "actual captured movement projection failure recovered: known commit, revoked target before adoption, exact retirement, retained peer, no second attempt"
                );
                continue;
            }

            let until = tokio::time::Instant::now() + Duration::from_secs(10);
            let done = loop {
                let r = status(&f, &key.id, &command.operation_id).await;
                if r.state == OperationState::Completed {
                    break r;
                }
                assert!(
                    !matches!(
                        r.state,
                        OperationState::Failed
                            | OperationState::Unknown
                            | OperationState::Cancelled
                    ),
                    "Movement failed: {r:?}"
                );
                assert!(
                    tokio::time::Instant::now() < until,
                    "Movement did not commit: {r:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            #[cfg(feature = "test-support")]
            if let Some(observed) = &final_control_observation {
                observed.validate_completed(&done);
            }
            if let Some(probe) = sdk_probe {
                super::sdk_movements::replacement_completed(
                    &f,
                    probe,
                    &command,
                    done.result.as_ref().unwrap(),
                )
                .await;
            }
            if let Some(probe) = &mcp_probe {
                probe.completed(&done).await;
                probe.replay().await;
            }
            #[cfg(feature = "test-support")]
            if let Some(state) = &lifecycle_registry_probe {
                // SQL completion can be observed before lifecycle attachment;
                // wait for the original owner to finish this exact probe.
                let until = tokio::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let observed = state.load(std::sync::atomic::Ordering::Acquire);
                    if observed >= 2 {
                        assert_eq!(observed, 2, "post-publication lifecycle attachment failed under actual registry contention");
                        break;
                    }
                    assert!(
                        tokio::time::Instant::now() < until,
                        "original lifecycle registry probe did not finish"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            // E-e: was 7 (+1) confirmed Store effects at attempt 1.
            assert_cut_once(
                &inspect(&f, &key.id, &command.operation_id).await,
                &native_phases(candidate_target, "Committed"),
                "completed",
            );
            assert_eq!(done.result.as_ref().unwrap()["connection_id"], candidate);
            assert_eq!(done.result.as_ref().unwrap()["generation"], 2);
            peers[1].live = false;
            wait_slots(&f, 2).await;
            #[cfg(feature = "test-support")]
            if let Some(observed) = &final_control_observation {
                let packets = probe_sequences(
                    &mut peers,
                    0,
                    &[2],
                    "replace-moved-remote-reaches-only-target",
                    true,
                )
                .await;
                observed.validate_public(&done, &packets);
            } else {
                probe(
                    &mut peers,
                    0,
                    &[2],
                    "replace-moved-remote-reaches-only-target",
                )
                .await;
            }
            #[cfg(not(feature = "test-support"))]
            probe(
                &mut peers,
                0,
                &[2],
                "replace-moved-remote-reaches-only-target",
            )
            .await;
            probe(
                &mut peers,
                2,
                if observer { &[] } else { &[0] },
                "replace-moved-target-preserves-original-role",
            )
            .await;
            if transfer_video {
                av::transfer::after_commit(
                    &f,
                    &mut peers,
                    &cid,
                    candidate,
                    source_video_handle.unwrap(),
                    replacement_video_handle.unwrap(),
                    retained_video.unwrap().0,
                    replacement_incoming_video_handle.unwrap(),
                    &mut original_video_sequence,
                )
                .await;
            } else if av {
                av::after_commit(
                    &f,
                    &mut peers,
                    &cid,
                    candidate,
                    source_video_handle.unwrap(),
                    replacement_video_handle.unwrap(),
                )
                .await;
            }
            let remote_revision = stream_revision(&f, "codec-source");
            stream_control(
                &mut peers[0].client,
                &cid,
                "codec-source",
                "control-retained-after-move",
                remote_revision,
                "stream.subscribe",
                json!({"subscriptions":[{"strm_id":"replacement-voice"}]}),
            )
            .await;
            probe(
                &mut peers,
                2,
                if observer { &[] } else { &[0] },
                "replace-retained-control-uses-current-durable-revision",
            )
            .await;
            let admin = f.server.store.authenticate(&f.admin).unwrap();
            let old = f
                .server
                .store
                .authenticate(&f.client.credential)
                .unwrap()
                .credential_id;
            f.server.store.revoke(&admin, &old).unwrap();
            f.server.store.revoke(&admin, &key.id).unwrap();
            if let Some(probe) = mcp_probe {
                probe.revoked_and_close().await;
            }
            key = f
                .server
                .store
                .issue(
                    &f.client.identity_id,
                    scope.clone(),
                    chrono::Utc::now().timestamp() + 600,
                )
                .unwrap();
            let mut cfg = canonical_http_config(&f);
            cfg.credential = key.token.clone();
            controller = CanonicalHttpClient::open(cfg).await.unwrap();
            controller
                .request_value(
                    "operation.cancel",
                    json!({"operation_id":command.operation_id}),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some("native-session".into()),
                        connection_id: command.connection_id.clone(),
                        operation_id: Some("late-cancel-moved-endpoint".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .ack()
                .unwrap();
            probe(
                &mut peers,
                0,
                &[2],
                "replace-moved-survives-old-source-and-controller-revoke",
            )
            .await;
            probe(
                &mut peers,
                2,
                if observer { &[] } else { &[0] },
                "replace-moved-target-still-current",
            )
            .await;
            assert_eq!(
                status(&f, &key.id, &command.operation_id).await.state,
                OperationState::Completed
            );
            let c = rusqlite::Connection::open(&f.config.database).unwrap();
            let (state, generation): (String, u64) = c
                .query_row(
                    "SELECT state,generation FROM connections WHERE id=?1",
                    [candidate],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!((state, generation), ("ready".into(), 2));
            let role:String=c.query_row("SELECT role FROM session_participants WHERE session_id='native-session' AND participant_id=?1",[&owner],|r|r.get(0)).unwrap();
            assert_eq!(
                role,
                if observer {
                    "observer"
                } else {
                    source_role.as_str()
                }
            );
            drop(c);
            let active = if !av && !observer && !revoke_endpoint && !revoke_target_key {
                subsequent_move(
                    &f,
                    &mut controller,
                    &key,
                    &cid,
                    &owner,
                    candidate,
                    &target.credential,
                    &mut peers,
                )
                .await
            } else {
                candidate.to_owned()
            };
            if revoke_target_key {
                let credential = f
                    .server
                    .store
                    .authenticate(&target.credential)
                    .unwrap()
                    .credential_id;
                f.server.store.revoke(&admin, &credential).unwrap();
            } else if revoke_endpoint {
                let revision: u64 = rusqlite::Connection::open(&f.config.database)
                    .unwrap()
                    .query_row(
                        "SELECT revision FROM endpoints WHERE id=?1",
                        [&endpoint],
                        |r| r.get(0),
                    )
                    .unwrap();
                f.server
                    .store
                    .execute_provisioning(
                        &admin.credential_id,
                        connect_protocol::provisioning::ProvisioningCommand::RevokeEndpoint {
                            operation_id: "revoke-established-replacement-endpoint".into(),
                            endpoint_id: endpoint.clone(),
                            expected_revision: revision,
                        },
                    )
                    .unwrap();
            } else {
                let target_peer = peers.pop().unwrap();
                let _ = target_peer.client.shutdown().await;
            }
            wait_slots(&f, 1).await;
            let until = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let c = rusqlite::Connection::open(&f.config.database).unwrap();
                let retired:bool=c.query_row("SELECT c.state='retired' AND l.retired=1 FROM connections c JOIN native_connection_lifetimes l ON l.connection_id=c.id WHERE c.id=?1",[&active],|r|r.get(0)).unwrap();
                drop(c);
                if retired {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < until,
                    "Established retirement was not recorded"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            for p in peers.iter_mut().skip(1) {
                p.live = false;
            }
            probe(
                &mut peers,
                0,
                &[],
                "replace-target-end-preserves-only-retained-peer",
            )
            .await;
            for peer in peers {
                let _ = peer.client.shutdown().await;
            }
            wait_slots(&f, 0).await;
            let movement_controller = super::sdk_movements::before_shutdown(&f).await;
            f.server.shutdown().await.unwrap();
            super::sdk_movements::shutdown_joined(movement_controller);
            #[cfg(feature = "test-support")]
            activation::continuation::owners_joined(&continuation_owners);
            eprintln!(
                "actual managed movement passed: observer={observer}; generation2, original-only retirement, current independent audio, latecancel and original authority revocation"
            );
            continue;
        }
        if let Some(client) = allocated_target.as_mut() {
            // Only separately authorized host silence may reach the isolated
            // target. Marked original call audio remains forbidden.
            let until = tokio::time::Instant::now() + Duration::from_millis(300);
            while tokio::time::Instant::now() < until {
                let Ok(packet) = tokio::time::timeout(
                    Duration::from_millis(100),
                    client.receive_native_media_datagram(),
                )
                .await
                else {
                    break;
                };
                let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&packet.unwrap()).unwrap();
                assert!(
                    packet.rtp.payload.iter().all(|b| matches!(*b, 0xff | 0x7f)),
                    "Provisional candidate received call audio"
                );
            }
        }
        if reject_answer {
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else if revoke_target_key {
            let target_key = f
                .server
                .store
                .authenticate(&target.credential)
                .unwrap()
                .credential_id;
            let admin = f.server.store.authenticate(&f.admin).unwrap();
            let store = f.server.store.clone();
            let began = tokio::time::Instant::now();
            tokio::task::spawn_blocking(move || store.revoke(&admin, &target_key))
                .await
                .unwrap()
                .unwrap();
            assert!(
                began.elapsed() < Duration::from_secs(2),
                "Allocated candidate retained an idle target authority reader"
            );
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else if revoke_endpoint {
            let endpoint_revision: u64 = rusqlite::Connection::open(&f.config.database)
                .unwrap()
                .query_row(
                    "SELECT revision FROM endpoints WHERE id=?1",
                    [&endpoint],
                    |r| r.get(0),
                )
                .unwrap();
            let store = f.server.store.clone();
            let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
            let endpoint = endpoint.clone();
            tokio::task::spawn_blocking(move || {
                store.execute_provisioning(
                    &admin,
                    connect_protocol::provisioning::ProvisioningCommand::RevokeEndpoint {
                        operation_id: "revoke-managed-replacement-target".into(),
                        endpoint_id: endpoint,
                        expected_revision: endpoint_revision,
                    },
                )
            })
            .await
            .unwrap()
            .unwrap();
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else if observer {
            let admin = f.server.store.authenticate(&f.admin).unwrap();
            f.server.store.revoke(&admin, &key.id).unwrap();
            key = f
                .server
                .store
                .issue(
                    &f.client.identity_id,
                    scope,
                    chrono::Utc::now().timestamp() + 600,
                )
                .unwrap();
            let mut cfg = canonical_http_config(&f);
            cfg.credential = key.token.clone();
            controller = CanonicalHttpClient::open(cfg).await.unwrap();
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else {
            controller.request_value("operation.cancel",json!({"operation_id":command.operation_id,"reason":"cancel actual Core preparation before allocation"}),CommandScope {conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:command.connection_id.clone(),operation_id:Some("cancel-actual-managed-preparation".into()),..Default::default()}).await.unwrap().ack().unwrap();
            stopped(
                &f,
                &key.id,
                &command.operation_id,
                OperationState::Cancelled,
            )
            .await;
        }
        let terminal = status(&f, &key.id, &command.operation_id).await;
        if let Some(probe) = sdk_probe {
            super::sdk_movements::replacement_stopped(
                &f,
                probe,
                terminal.state,
                &key.token,
                observer && !reject_answer && !revoke_endpoint && !revoke_target_key,
            )
            .await;
        }
        // E-e: was 2/4/6/10 Store effects at attempt 1, one Unknown when the
        // start answer was rejected and the rest confirmed. Each stage the
        // owner began is taken once and stopped once; only the rejected
        // start stays uncertain; nothing was cut, so connect-durable holds
        // no attempt.
        let stopped_view = inspect(&f, &key.id, &command.operation_id).await;
        let started_ok = start_media && !reject_answer;
        for (phase, taken) in [
            ("Prepared", true),
            ("Allocated", allocate),
            ("Started", started_ok),
            ("StartUncertain", reject_answer),
        ] {
            assert_eq!(phase_count(&stopped_view, phase), usize::from(taken), "{phase}: {stopped_view:?}");
        }
        assert!(stopped_view
            .owner
            .as_ref()
            .unwrap()
            .phases
            .iter()
            .filter(|p| phase_name(p).contains("Uncertain"))
            .all(|p| reject_answer && phase_name(p) == "StartUncertain"));
        assert!(stopped_view.durable_effects.is_empty(), "{stopped_view:?}");
        controller.transition(command.clone()).await.unwrap();
        assert_eq!(
            status(&f, &key.id, &command.operation_id).await.state,
            terminal.state
        );
        probe(&mut peers, 0, &[1], "replace-after-stop-remote-audio").await;
        probe(
            &mut peers,
            1,
            if observer { &[] } else { &[0] },
            "replace-after-stop-source-role",
        )
        .await;
        if !revoke_endpoint {
            // A distinct later root can reserve the engine's one preparation slot.
            let mut next = command.clone();
            next.operation_id = "second-actual-managed-preparation".into();
            controller.transition(next.clone()).await.unwrap();
            wait_prepared(&f, &key.id, &next.operation_id).await;
            controller
                .request_value(
                    "operation.cancel",
                    json!({"operation_id":next.operation_id}),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some("native-session".into()),
                        connection_id: next.connection_id.clone(),
                        operation_id: Some("cancel-second-managed-preparation".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .ack()
                .unwrap();
            stopped(&f, &key.id, &next.operation_id, OperationState::Cancelled).await;
        }
        let c = rusqlite::Connection::open(&f.config.database).unwrap();
        let count: u64 = c
            .query_row("SELECT COUNT(*) FROM connections", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 2);
        let role:String=c.query_row("SELECT role FROM session_participants WHERE session_id='native-session' AND participant_id=?1",[&owner],|r|r.get(0)).unwrap();
        assert_eq!(
            role,
            if observer {
                "observer"
            } else {
                source_role.as_str()
            }
        );
        drop(c);
        if let Some(client) = allocated_target {
            let _ = client.shutdown().await;
        }
        for peer in peers {
            let _ = peer.client.shutdown().await;
        }
        wait_slots(&f, 0).await;
        let movement_controller = super::sdk_movements::before_shutdown(&f).await;
        f.server.shutdown().await.unwrap();
        super::sdk_movements::shutdown_joined(movement_controller);
        #[cfg(feature = "test-support")]
        activation::continuation::owners_joined(&continuation_owners);
        eprintln!(
            "actual Core replacement phase passed: observer={observer}, endpoint_revoked={revoke_endpoint}, target_key_revoked={revoke_target_key}, allocated={allocate}, resources_started={start_media}, rejected_answer={reject_answer}; one attempt per phase, provisional target media closed, original audio/role retained, actual cancellation/retirement and capacity reuse"
        );
    }
}

async fn subsequent_move(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    key: &connect_store::IssuedCredential,
    cid: &str,
    owner: &str,
    source: &str,
    old_credential: &str,
    peers: &mut Vec<Peer>,
) -> String {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    let target = party_with_scope(f, &f.client.identity_id, 282, vec!["audio".into()], scope);
    let endpoint: String = rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT id FROM endpoints WHERE device_id=?1",
            [&target.device_id],
            |r| r.get(0),
        )
        .unwrap();
    let command = TransitionCommand {
        operation_id: "actual-managed-replacement-generation-three".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(source.into()),
        expected_revision: revision(f),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: "codec-source".into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let public = controller.transition(command.clone()).await.unwrap();
    let prepared = wait_prepared(f, &key.id, &command.operation_id).await;
    let original_cutoff = decoded_readiness::original_cutoff(&prepared);
    // E-e: the plan is owner memory: the owner's candidate.
    let planned = inspect(f, &key.id, &command.operation_id)
        .await
        .owner
        .and_then(|o| o.candidate)
        .expect("owner names the second candidate");
    assert_eq!(planned.generation, 3);
    let candidate = planned.connection_id.clone();
    let mut client = CanonicalClient::open(target).await.unwrap();
    let offer = json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":"replacement-third-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id}});
    client
        .allocate_native_replacement_target(
            &command,
            &public,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await
        .unwrap();
    let (_, scope) = client
        .begin_native_replacement_media(&command, &public, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    let answer = client.receive_control().await.unwrap();
    assert_eq!(answer.kind(), "connection.answer");
    let handle = handle(&answer);
    let callback = client.receive_control().await.unwrap();
    assert_eq!(callback.kind(), "connection.offer");
    let decoded_preparation =
        decoded_readiness::answer(&mut client, &callback, &scope, original_cutoff).await;
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let r = status(f, &key.id, &command.operation_id).await;
        // E-e: was 5 confirmed Store effects.
        let view = inspect(f, &key.id, &command.operation_id).await;
        if phase_count(&view, "Started") > 0 {
            assert_phases_once(&view, &native_phases(false, "Started"));
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "Second replacement did not activate: {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    peers.push(Peer {
        client,
        config: None,
        identity: f.client.identity_id.clone(),
        participant: owner.into(),
        id: candidate.clone(),
        handle,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    });
    let _frozen_decoded_ready = decoded_readiness::confirm(
        &mut peers[3],
        decoded_preparation,
        None,
        controller,
        &command,
        &prepared,
    )
    .await;
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let r = status(f, &key.id, &command.operation_id).await;
        if r.state == OperationState::Completed {
            assert_eq!(r.result.as_ref().unwrap()["generation"], 3);
            // E-e: was 7 Store effects.
            assert_cut_once(
                &inspect(f, &key.id, &command.operation_id).await,
                &native_phases(false, "Committed"),
                "completed",
            );
            break;
        }
        assert!(
            !matches!(r.state, OperationState::Unknown | OperationState::Failed),
            "Second movement failed: {r:?}"
        );
        assert!(
            tokio::time::Instant::now() < until,
            "Second movement did not complete: {r:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    peers[2].live = false;
    wait_slots(f, 2).await;
    probe(
        peers,
        0,
        &[3],
        "replace-generation-three-retains-main-remote-audio",
    )
    .await;
    probe(peers, 3, &[0], "replace-generation-three-target-publishes").await;
    let remote_revision = stream_revision(f, "codec-source");
    stream_control(
        &mut peers[0].client,
        cid,
        "codec-source",
        "control-retained-after-generation-three",
        remote_revision,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"replacement-third-voice"}]}),
    )
    .await;
    probe(
        peers,
        3,
        &[0],
        "replace-generation-three-retained-control-stays-current",
    )
    .await;
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let old = f
        .server
        .store
        .authenticate(old_credential)
        .unwrap()
        .credential_id;
    f.server.store.revoke(&admin, &old).unwrap();
    probe(
        peers,
        0,
        &[3],
        "replace-generation-three-survives-generation-two-key-loss",
    )
    .await;
    probe(
        peers,
        3,
        &[0],
        "replace-generation-three-keeps-current-target-key",
    )
    .await;
    eprintln!(
        "actual generation-three movement passed: retained native remote, new logical stream, generation-two key loss, no replacement rollback"
    );
    candidate
}

#[tokio::test]
async fn production_replacement_known_commit_metadata_failure_and_target_loss_retire_without_replay(
) {
    exercise_replacement_mode(true, true, false, true, true).await;
}

#[path = "replacement/telephone.rs"]
mod telephone;

#[tokio::test]
async fn production_mcp_device_movement_keeps_decoded_generation_two_audio_original_recovery_and_current_authority(
) {
    for algorithm in ["EdDSA", "ES256"] {
        exercise_replacement_with_control(
            true,
            true,
            false,
            true,
            false,
            Some(algorithm),
            true,
            None,
            false,
        )
        .await;
        eprintln!(
            "MCP device movement {algorithm}: speaker/observer, current endpoint/target revocation, retained remote, decoded generation-two media, original replay/recovery, one effect per phase and joined owners"
        );
    }
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_final_metadata_busy_releases_actual_store_writer_and_keeps_original_media_until_same_cut(
) {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::FinalControl(final_control::Case::Resume),
    )
    .await;
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_final_metadata_busy_actual_revocation_refuses_same_started_attempt_without_replay()
{
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::FinalControl(final_control::Case::Revoke),
    )
    .await;
}
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_final_metadata_busy_original_publication_expiry_never_becomes_not_submitted_or_replayed(
) {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::FinalControl(final_control::Case::Expire),
    )
    .await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_actual_publication_service_unwind_releases_all_writers_before_owned_post_and_resource_drop(
) {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::FinalControl(final_control::Case::PostPanic),
    )
    .await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_real_post_begin_sql_failure_is_not_retried_or_relabelled_not_submitted() {
    exercise_replacement_with_av_control(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        false,
        ActivationAudit::FinalControl(final_control::Case::BeginFault),
    )
    .await;
}
