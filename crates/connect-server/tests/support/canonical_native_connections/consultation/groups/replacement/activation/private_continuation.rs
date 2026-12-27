//! Real private ancestry, never a fabricated floor or a public fallback.
//! These controls deliberately fail if the existing signed private replacement
//! cannot reach the actual move or cannot retain its ordinary private audience.
use super::*;
#[path = "private_continuation/evidence.rs"]
mod evidence;
use evidence::{assert_private_ancestry, movement, Wake};
#[path = "private_continuation/publication_retirement.rs"]
mod publication_retirement;

#[derive(Clone, Copy)]
enum Case {
    OriginalPrivate,
    OrdinaryReplacement,
    PausedReplacement,
    RevokedRemoteBeforeReady,
    CancelledBeforeReady,
    OriginalExpiresAfterMove,
    RevokedPartnerAfterCommit,
    RevokedRemoteAfterCommit,
    RevokedPartnerAfterInstall,
    RevokedRemoteAfterInstall,
}

impl Case {
    fn after_install(self) -> bool {
        matches!(
            self,
            Self::RevokedPartnerAfterInstall | Self::RevokedRemoteAfterInstall
        )
    }

    fn revokes(self) -> bool {
        self.after_install()
            || matches!(
                self,
                Self::RevokedPartnerAfterCommit | Self::RevokedRemoteAfterCommit
            )
    }
}

#[tokio::test]
async fn production_original_private_consultation_retains_ordinary_policy_control() {
    exercise(Case::OriginalPrivate).await;
}

#[tokio::test]
async fn production_completed_private_replacement_retains_partner_and_excludes_public_remote() {
    exercise(Case::OrdinaryReplacement).await;
}

#[tokio::test]
async fn production_paused_private_replacement_refusal_never_falls_back_to_public_media() {
    exercise(Case::PausedReplacement).await;
}

#[tokio::test]
async fn production_held_remote_revocation_fences_private_preroll_before_ready() {
    exercise(Case::RevokedRemoteBeforeReady).await;
}

/// The person changing devices cancels. The pair they left untouched goes on
/// talking, the held caller still hears neither, and the return still works.
#[tokio::test]
async fn production_cancelled_private_replacement_keeps_the_original_pair_and_its_return() {
    exercise(Case::CancelledBeforeReady).await;
}

/// The new device has a longer grant than the one that began the private talk.
/// Moving to it does not make the talk last any longer.
#[tokio::test]
async fn production_private_replacement_ends_when_the_original_grant_would_have() {
    exercise(Case::OriginalExpiresAfterMove).await;
}

/// Leaves time for the whole private setup and the move before the end.
const SHORT_GRANT: i64 = 75;

async fn exercise(case: Case) {
    let original_ends = chrono::Utc::now().timestamp() + SHORT_GRANT;
    let (running, source_config) = if matches!(case, Case::OriginalExpiresAfterMove) {
        codecs::setup_with_client_until(original_ends).await
    } else {
        let (running, (), source) = codecs::setup_with_host_and_source(|_| ()).await;
        (running, source)
    };
    let codecs::Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = running;
    let room = clients[1]
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|room| room.id == cid)
        .unwrap();
    let participant = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let primary = clients.pop().unwrap();
    let public_remote = clients.pop().unwrap();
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
            public_remote,
            f.peer.identity_id.clone(),
            participant(&f.peer.identity_id),
            "codec-source",
            sh,
        ),
        make(
            primary,
            f.client.identity_id.clone(),
            participant(&f.client.identity_id),
            "codec-target",
            th,
        ),
    ];
    peers[0].config = Some(source_config);
    // Movement needs a committed public start. Exercise both physical
    // directions with the original sender clocks before adding a private leg.
    probe(&mut peers, 0, &[1], "public-before-private-in").await;
    probe(&mut peers, 1, &[0], "public-before-private-out").await;
    crate::canonical_native_connections::session_activation::observed(
        &f,
        &cid,
        &["codec-source", "codec-target"],
        "active",
    )
    .await;
    let private = enroll(
        &f,
        &mut peers[1].client,
        &cid,
        "replacement-private-partner",
        485,
        false,
    )
    .await;
    peers.push(private);
    // Public signed consult + actual native private invitation establishes the
    // original physical pair. No test SQL changes create or alter its floor.
    let group = begin(
        &f,
        &mut peers,
        &cid,
        "private-before-device-replacement",
        1,
        0,
        2,
    )
    .await;
    probe(&mut peers, 1, &[2], "private-original-primary-to-partner").await;
    probe(&mut peers, 2, &[1], "private-original-partner-to-primary").await;
    probe(
        &mut peers,
        0,
        &[],
        "private-original-public-remote-excluded",
    )
    .await;

    let consultation = wait_state(&f, &group.key.id, &group.command.operation_id, true).await;
    assert_eq!(consultation.record_id, group.record);
    let plan = assert_private_ancestry(&f, &group.record, &peers[1].id, &peers[2].id);
    let [effect] = consultation.effects.as_slice() else {
        panic!("one private audience cut required")
    };
    assert_eq!(effect.id, plan["effect"]);
    assert_eq!(effect.state, EffectState::Confirmed);
    assert_eq!(effect.attempt, 1);
    assert_eq!(
        consultation.result.as_ref().unwrap()["admitted_connection_ids"],
        json!([peers[2].id])
    );
    let selection: Value = serde_json::from_str(plan["selection"].as_str().unwrap()).unwrap();
    let physical = |peer: &Peer| {
        let read = f
            .server
            .service
            .private_audio_routes_for_test(&peer.id)
            .unwrap();
        let observed = read["runtime_connection"].as_str().unwrap();
        let groups = read["groups"].as_array().unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0]["record"], group.record);
        assert_eq!(groups[0]["alive"], true);
        assert_eq!(groups[0]["selected"], true);
        assert_eq!(groups[0]["members_registered"], true);
        let ports = selection["private"].as_array().unwrap();
        let port = ports
            .iter()
            .find(|p| p["connection_id"] == peer.id)
            .unwrap();
        assert_eq!(port["runtime_connection_id"], observed);
        observed.to_owned()
    };
    let old_core = physical(&peers[1]);
    let partner_core = physical(&peers[2]);
    let held = f
        .server
        .store
        .held_origin_for_test("native-session", &peers[0].id)
        .unwrap();
    let public_core = held.runtime_connection_id().to_owned();
    assert_eq!(selection["remote"]["runtime_connection_id"], public_core);
    drop(held);

    if matches!(case, Case::OriginalPrivate) {
        restore(&f, &mut peers, &cid, &group).await;
        probe(
            &mut peers,
            0,
            &[1],
            "private-original-return-retains-public-remote",
        )
        .await;
        probe(
            &mut peers,
            1,
            &[0],
            "private-original-return-retains-primary",
        )
        .await;
        for peer in peers {
            peer.client.shutdown().await.unwrap();
        }
        f.server.shutdown().await.unwrap();
        return;
    }

    let mut target_scope = Scope::collaboration(vec!["*".into()]);
    target_scope.operations.push("stream.subscribe".into());
    let target = party_with_scope(
        &f,
        &f.client.identity_id,
        486,
        vec!["audio".into()],
        target_scope,
    );
    let endpoint = endpoint_of(&f, &target.device_id);
    let old_owners = if case.revokes() {
        publication_retirement::observe(
            &f,
            &old_core,
            "old",
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await
    } else {
        Vec::new()
    };
    let mut grant = Scope::collaboration(vec!["*".into()]);
    grant.operations.extend([
        "connection.replace".into(),
        "operation.cancel".into(),
        "session.consult.return".into(),
    ]);
    let key = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            grant,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut cfg = canonical_http_config(&f);
    cfg.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
    let command = TransitionCommand {
        operation_id: "actual-private-primary-replacement".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        connection_id: Some(peers[1].id.clone()),
        expected_revision: revision(&f),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            // Keep the actual private partner. The held public remote cannot
            // serve as evidence for a private replacement audience.
            retained_connid: peers[2].id.clone(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let prepared_wake = Wake::arm(&f, &command.operation_id, true);
    let finished = Wake::arm(&f, &command.operation_id, false);
    let root = controller
        .transition(command.clone())
        .await
        .expect("actual private source must be accepted without rewriting its context");
    let record = root.record_id.as_ref().unwrap().as_str();
    prepared_wake
        .before(
            tokio::time::Instant::now() + Duration::from_secs(10),
            record,
        )
        .await;
    let reply = controller
        .request_value(
            "operation.get",
            json!({"operation_id":command.operation_id}),
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some(command.session_id.clone()),
                connection_id: command.connection_id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    reply.ack().unwrap();
    assert_eq!(reply.frames.len(), 2);
    let update = &reply.frames[0];
    assert_eq!(update.kind(), "operation.updated");
    let payload = &update.original()["payload"];
    assert_eq!(payload["operation_id"], command.operation_id);
    assert_eq!(payload["record_id"], record);
    assert_eq!(payload["state"], "preparing");
    assert_eq!(payload["native_replacement_prepared"], true);
    let prepared = status(&f, &key.id, &command.operation_id).await;
    assert_eq!(prepared.state, OperationState::Preparing);
    assert_eq!(prepared.record_id, record);
    // All four controllers participate in the scene check. The held
    // remote and an unrelated connection must never gain a private port.
    let roles = |connection: &str| {
        f.server
            .service
            .private_replacement_roles_for_test(record, connection)
            .expect("original private move")
    };
    assert_eq!(roles(&public_core), (true, false));
    assert_eq!(roles(&old_core), (false, true));
    assert_eq!(roles(&partner_core), (false, true));
    assert_eq!(roles("unrelated-controller"), (false, false));
    // The consultation owns the selected directions while the candidate
    // is still muted. An ordinary enrollment wake cannot replace them.
    let pair = f
        .server
        .service
        .native_audio_pair_for_test(&peers[1].id, &peers[2].id);
    assert!(
        matches!(pair, Some((Some(_), Some(_)))),
        "private directions at admission: {pair:?}"
    );
    let media_deadline = f
        .server
        .service
        .private_replacement_deadline_for_test(
            &prepared.record_id,
            &command.operation_id,
            &old_core,
            &partner_core,
            &group.record,
        )
        .expect("the installed move must own this exact private pair");
    let cutoff = decoded_readiness::original_cutoff(&prepared).min(media_deadline);
    let mut client = CanonicalClient::open(target.clone()).await.unwrap();
    let offer = json!({"substrate":"quic", "capabilities":capabilities(),
        "streams_offered":[{"id":"private-replacement-voice", "kind":"audio", "direction":"sendrecv", "codec_preferences":["g.711-mu"]}]});
    client
        .allocate_native_replacement_target(
            &command,
            &root,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await
        .unwrap();
    let (request, scope) = client
        .begin_native_replacement_media(&command, &root, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    let answer = tokio::time::timeout_at(cutoff, client.receive_control())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "private replacement start: {:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], request);
    let target_handle = handle(&answer);
    let callback = tokio::time::timeout_at(cutoff, client.receive_control())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    let decoder = decoded_readiness::answer(&mut client, &callback, &scope, cutoff).await;
    assert_eq!(
        f.server
            .service
            .native_audio_pair_for_test(&peers[1].id, &peers[2].id),
        pair,
        "a pending candidate must preserve the private direction generations"
    );
    let candidate = scope.connection_id.clone().unwrap();
    if matches!(case, Case::CancelledBeforeReady) {
        controller
            .request(
                self::payload(
                    "operation.cancel",
                    json!({"operation_id":command.operation_id}),
                ),
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    operation_id: Some("cancel-private-replacement".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        finished.before(cutoff, record).await;
        let ended = status(&f, &key.id, &command.operation_id).await;
        assert_eq!(ended.record_id, record);
        assert_eq!(ended.state, OperationState::Cancelled, "{ended:?}");
        assert!(f
            .server
            .store
            .held_origin_for_test("native-session", &candidate)
            .is_err());
        // The server may already have closed the discarded device.
        let _ = client.shutdown().await;
        assert_eq!(physical(&peers[1]), old_core);
        assert_eq!(physical(&peers[2]), partner_core);
        probe(&mut peers, 1, &[2], "cancelled-move-primary-to-partner").await;
        probe(&mut peers, 2, &[1], "cancelled-move-partner-to-primary").await;
        probe(&mut peers, 0, &[], "cancelled-move-remote-still-excluded").await;
        restore(&f, &mut peers, &cid, &group).await;
        probe(&mut peers, 0, &[1], "cancelled-move-return-from-remote").await;
        probe(&mut peers, 1, &[0], "cancelled-move-return-to-remote").await;
        for peer in peers {
            peer.client.shutdown().await.unwrap();
        }
        f.server.shutdown().await.unwrap();
        return;
    }
    if matches!(case, Case::RevokedRemoteBeforeReady) {
        // The only receiver here is the authorized, still muted candidate.
        // Retain the exact packet epoch across key withdrawal without signing Ready.
        let speaker = &mut peers[group.candidate];
        use rvoip_uctp::substrate::{observe_native_media_datagram, ObservedNativeMediaDatagram};
        decoded_readiness::while_retained_audio_from(
            &speaker.client,
            speaker.handle,
            &mut speaker.sequence,
            speaker.clock,
            audio_probe_ssrc(group.candidate),
            cutoff,
            async {
                loop {
                    let bytes = client.receive_native_media_datagram().await.unwrap();
                    if let ObservedNativeMediaDatagram::Rtp(packet) =
                        observe_native_media_datagram(&bytes).unwrap()
                    {
                        assert_eq!(packet.stream_local_id, target_handle);
                        break;
                    }
                }
            },
        )
        .await;
        let current = f
            .server
            .service
            .private_preroll_epoch_for_test(record, &group.record, &public_core)
            .expect("current closed-pair preparation");
        assert!(current());
        let held = peers[group.remote].config.as_ref().unwrap();
        publication_retirement::revoke_original_key(
            &f,
            held.signing_key_id.clone(),
            cutoff,
            "private-key-revoked-before-ready",
        )
        .await;
        assert!(!current(), "a queued preroll outlived the held remote");
        finished.before(cutoff, record).await;
        let final_state = status(&f, &key.id, &command.operation_id).await;
        assert_eq!(final_state.record_id, record);
        assert_eq!(final_state.state, OperationState::Failed);
        f.server.shutdown().await.unwrap();
        return;
    }
    assert_eq!(
        client
            .native_replacement_readiness()
            .unwrap()
            .target_generation(),
        2
    );
    let pause = if case.after_install() {
        Some(
            f.server
                .service
                .pause_canonical_replacement_ordinary_promotion_for_test(&prepared.record_id)
                .unwrap(),
        )
    } else if matches!(case, Case::PausedReplacement) || case.revokes() {
        Some(
            f.server
                .service
                .pause_canonical_replacement_projection_for_test(&prepared.record_id)
                .unwrap(),
        )
    } else {
        None
    };
    peers.push(Peer {
        client,
        config: Some(target),
        identity: f.client.identity_id.clone(),
        participant: participant(&f.client.identity_id),
        id: candidate.clone(),
        handle: target_handle,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    });
    if case.revokes() {
        publication_retirement::finish(
            f,
            peers,
            group,
            controller,
            command,
            key.id,
            prepared,
            candidate,
            old_core,
            partner_core,
            public_core,
            cutoff,
            pause.unwrap(),
            old_owners,
            decoder,
            case,
        )
        .await;
        return;
    }
    let frozen = decoded_readiness::confirm_private_pair(
        &mut peers,
        &group,
        decoder,
        &mut controller,
        &command,
        &prepared,
    )
    .await;
    if let Some(pause) = pause {
        if tokio::time::timeout_at(
            cutoff.min(tokio::time::Instant::now() + Duration::from_secs(5)),
            pause.entered(),
        )
        .await
        .is_err()
        {
            panic!("actual private replacement never reached Core commit; refusal witness is NOT qualified: {:?}", status(&f, &key.id, &command.operation_id).await);
        }
        let current = status(&f, &key.id, &command.operation_id).await;
        assert_eq!(current.state, OperationState::Committing);
        assert!(current.result.is_none());
        movement(&f, &command, &group.record, &prepared.record_id, false);
        assert!(f
            .server
            .store
            .held_origin_for_test("native-session", &candidate)
            .is_err());
        let (target_core, partner_granted) = pause
            .pending_private_pair(
                &candidate,
                &prepared.record_id,
                &group.record,
                &partner_core,
            )
            .unwrap();
        assert!(partner_granted);
        assert_ne!(target_core, old_core);
        let session = f
            .server
            .service
            .canonical_session_metadata_for_test("native-session")
            .unwrap();
        {
            let current = session.read().unwrap();
            assert!(
                !current
                    .connections
                    .contains_key(&rvoip_core::ids::ConnectionId::from_string(
                        old_core.clone()
                    )),
                "private old Core route must really be retired"
            );
            assert!(
                current
                    .connections
                    .contains_key(&rvoip_core::ids::ConnectionId::from_string(
                        target_core.clone()
                    )),
                "private target must really own its Core route"
            );
        }
        assert_private_ancestry(&f, &group.record, &peers[1].id, &peers[2].id);
        let (observed, public_granted) = pause
            .pending_private_pair(&candidate, &prepared.record_id, &group.record, &public_core)
            .expect("the live grant must remain observable");
        assert_eq!(observed, target_core);
        assert!(
            !public_granted,
            "actual private ancestry must definitively refuse public continuation"
        );
        peers[1].live = false;
        let diagnostic =
            super::continuation::PausedAudioDiagnostic::arm(&f, Ok(&partner_core), &target_core);
        // The selected private pair is physically cut while its original
        // Ready receipt waits. Exercise both directions with fresh media and
        // every other receiver sampled to exclude public fallback.
        let verify = async {
            // The partner kept sending until Ready. Its final in-flight
            // frames still belong to that same directed pair. Check that
            // audience through measured quiet before reversing the source,
            // then prove both directions again with fresh packets.
            probe(
                &mut peers,
                2,
                &[3],
                "paused-private-partner-preroll-boundary",
            )
            .await;
            probe(
                &mut peers,
                3,
                &[2],
                "paused-private-target-to-original-partner",
            )
            .await;
            probe(
                &mut peers,
                2,
                &[3],
                "paused-private-partner-to-selected-target",
            )
            .await;
            probe(
                &mut peers,
                0,
                &[],
                "paused-private-held-remote-never-enters-target",
            )
            .await;
        };
        #[cfg(feature = "test-support")]
        with_private_writer_and_sql_held(&f, &cid, verify).await;
        #[cfg(not(feature = "test-support"))]
        verify.await;
        drop(diagnostic);
        movement(&f, &command, &group.record, &prepared.record_id, false);
        assert!(f
            .server
            .store
            .held_origin_for_test("native-session", &candidate)
            .is_err());
        pause.release();
        tokio::time::timeout_at(cutoff, pause.left()).await.unwrap();
    }
    finished.before(cutoff, &prepared.record_id).await;
    let done = status(&f, &key.id, &command.operation_id).await;
    assert_eq!(done.state, OperationState::Completed, "{done:?}");
    assert_eq!(done.record_id, prepared.record_id);
    assert_eq!(done.result.as_ref().unwrap()["connection_id"], candidate);
    assert_eq!(done.result.as_ref().unwrap()["generation"], 2);
    movement(&f, &command, &group.record, &prepared.record_id, true);
    let active = f
        .server
        .store
        .held_origin_for_test("native-session", &candidate)
        .unwrap();
    assert_eq!(active.offer_record_id(), prepared.record_id);
    assert_eq!(active.generation(), 2);
    let seal = active.private_successor_capture().unwrap();
    assert_eq!(seal["consultation_record_id"], group.record);
    assert_eq!(seal["predecessor"]["runtime_connection_id"], old_core);
    assert_eq!(
        seal["target"]["runtime_connection_id"],
        active.runtime_connection_id()
    );
    drop(active);
    peers[1].live = false;
    // This is a required existing-policy control, not permission to invent a
    // public route for a private source. A stale primary floor must fail here;
    // such a failure is a separate real projection gap, not an allowed skip.
    probe(
        &mut peers,
        2,
        &[3],
        "completed-private-partner-to-replacement",
    )
    .await;
    probe(
        &mut peers,
        3,
        &[2],
        "completed-private-replacement-to-partner",
    )
    .await;
    probe(
        &mut peers,
        0,
        &[],
        "completed-private-public-remote-remains-excluded",
    )
    .await;
    if matches!(case, Case::OriginalExpiresAfterMove) {
        let ends = seal["private_expires_at"].as_i64().unwrap();
        assert!(ends <= original_ends, "{ends} after {original_ends}");
        let now = || chrono::Utc::now().timestamp();
        assert!(now() < ends, "the setup took longer than the short grant");
        while now() <= ends {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let fresh = &peers[3].config.as_ref().unwrap().credential;
        f.server
            .store
            .authenticate(fresh)
            .expect("the new device's own grant is still live");
        probe(&mut peers, 2, &[], "ended-private-partner-is-silent").await;
        probe(&mut peers, 3, &[], "ended-private-new-device-is-silent").await;
        probe(&mut peers, 0, &[], "ended-private-remote-still-excluded").await;
        for peer in peers {
            // Ending the private talk may already have closed either device.
            let _ = peer.client.shutdown().await;
        }
        f.server.shutdown().await.unwrap();
        return;
    }
    let replay = controller.transition(command.clone()).await.unwrap();
    assert_eq!(
        replay.record_id.as_ref().map(|id| id.as_str()),
        Some(done.record_id.as_str())
    );
    assert_eq!(replay.result, done.result);
    let replayed = status(&f, &key.id, &command.operation_id).await;
    assert_eq!(replayed.effects, done.effects);
    movement(&f, &command, &group.record, &prepared.record_id, true);
    let returning = TransitionCommand {
        operation_id: "private-successor-return-to-held-remote".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        connection_id: Some(candidate.clone()),
        expected_revision: revision(&f),
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: group.record.clone(),
            retained_connid: peers[0].id.clone(),
        },
        payload_extensions: Default::default(),
    };
    // Neither the retired device nor a different retained slot can claim
    // the saved public program. Both denials must leave the real return usable.
    let mut stale = returning.clone();
    stale.operation_id = "private-return-retired-device".into();
    stale.connection_id = command.connection_id.clone();
    let mut wrong_remote = returning.clone();
    wrong_remote.operation_id = "private-return-wrong-remote".into();
    wrong_remote.intent = TransitionIntent::ConsultReturn {
        consultation_record_id: group.record.clone(),
        retained_connid: peers[2].id.clone(),
    };
    for invalid in [stale, wrong_remote] {
        let rejection = controller.transition(invalid).await.unwrap_err();
        assert!(
            matches!(&rejection, connect_client::ClientError::Application(e) if e.code == "forbidden"),
            "invalid private return reached admission: {rejection:?}"
        );
        assert_eq!(revision(&f), returning.expected_revision);
    }
    #[cfg(feature = "test-support")]
    let return_pause = matches!(case, Case::PausedReplacement).then(|| {
        f.server
            .service
            .pause_canonical_private_return_recording_for_test(&returning.operation_id)
            .unwrap()
    });
    controller.transition(returning.clone()).await.unwrap();
    #[cfg(feature = "test-support")]
    if let Some(pause) = return_pause {
        tokio::time::timeout(Duration::from_secs(7), pause.entered())
            .await
            .unwrap();
        assert_eq!(installed_private_endpoints(&f), 0);
        assert!(status(&f, &key.id, &returning.operation_id)
            .await
            .result
            .is_none());
        with_private_writer_and_sql_held(&f, &cid, async {
            probe(&mut peers, 0, &[3], "held-return-remote-to-new-device").await;
            probe(&mut peers, 3, &[0], "held-return-new-device-to-remote").await;
        })
        .await;
        pause.release();
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
    }
    let returned = wait_state(&f, &key.id, &returning.operation_id, true).await;
    assert_eq!(
        returned.result.as_ref().unwrap()["retired_connection_ids"],
        json!([peers[2].id])
    );
    peers[2].live = false;
    probe(
        &mut peers,
        0,
        &[3],
        "private-successor-return-held-remote-to-new-device",
    )
    .await;
    probe(
        &mut peers,
        3,
        &[0],
        "private-successor-return-new-device-to-held-remote",
    )
    .await;
    let return_replay = controller.transition(returning.clone()).await.unwrap();
    assert_eq!(
        return_replay.record_id.as_ref().map(|id| id.as_str()),
        Some(returned.record_id.as_str())
    );
    assert_eq!(return_replay.result, returned.result);
    let return_replayed = status(&f, &key.id, &returning.operation_id).await;
    assert_eq!(return_replayed.effects, returned.effects);
    drop(frozen);
    for peer in peers {
        peer.client.shutdown().await.unwrap();
    }
    drop(controller);
    f.server.shutdown().await.unwrap();
}
