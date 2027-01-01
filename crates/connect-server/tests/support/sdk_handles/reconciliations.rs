//! Both owned SDK peers follow future publication through the current journal.
use super::selection_packets::audio_only;
use super::selections::{drain, receive, revision, send, stream};
use super::*;
use crate::canonical_native_connections::{command_facts, operation_read};
use sdk::{Direction, Medium, NativeReconciliationPhase as Phase, StreamSelector};
async fn observed(
    target: &sdk::Connection,
    phase: Phase,
    revision: u64,
) -> sdk::NativeReconciliation {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        if let Some(status) = target.native_reconciliation().unwrap() {
            if status.phase == phase
                && target
                    .native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision
                    .get()
                    == revision
            {
                return status;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "SDK reconciliation missing: {:?}",
            target.native_reconciliation().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
/// The save of any answer of the receiving device fails until the trigger is
/// dropped.
fn refuse_target_results(db: &rusqlite::Connection, trigger: &str) {
    db.execute_batch(&format!(
        "CREATE TRIGGER {trigger} BEFORE INSERT ON durable_journal_facts
         WHEN json_extract(CAST(NEW.body AS TEXT),'$.change.Device.Result') IS NOT NULL
           AND EXISTS(SELECT 1 FROM durable_journal_facts AS original
                      WHERE original.seq=NEW.original_seq
                        AND json_extract(CAST(original.body AS TEXT),
                                '$.change.Device.Accept.seed.connection')='selection-target')
         BEGIN SELECT RAISE(ABORT,'isolated SDK recording failure'); END;"
    ))
    .unwrap();
}
/// The commands accepted for the receiving device, oldest first, each with the
/// answer that the journal holds for it.
fn target_commands(db: &rusqlite::Connection) -> Vec<(String, Option<Value>)> {
    let mut query = db
        .prepare(
            "SELECT accepted.mutation_id,
                    (SELECT json_extract(CAST(fact.body AS TEXT),'$.change.Device.Result.payload')
                     FROM durable_journal_facts AS fact
                     WHERE fact.original_seq=accepted.seq
                       AND json_extract(CAST(fact.body AS TEXT),'$.change.Device.Result') IS NOT NULL)
             FROM durable_journal_facts AS accepted
             WHERE json_extract(CAST(accepted.body AS TEXT),
                       '$.change.Device.Accept.seed.connection')='selection-target'
             ORDER BY accepted.seq",
        )
        .unwrap();
    let rows = query
        .query_map([], |r| Ok((r.get(0)?, r.get::<_, Option<String>>(1)?)))
        .unwrap();
    rows.map(|row| {
        let (operation, answer) = row.unwrap();
        // The journal keeps the answer as the bytes of its JSON text.
        let answer = answer.map(|text| {
            let bytes: Vec<u8> = serde_json::from_str(&text).unwrap();
            serde_json::from_slice(&bytes).unwrap()
        });
        (operation, answer)
    })
    .collect()
}
/// An answer that could not be saved is saved with the next saved command,
/// here one of the other side.
async fn saved_with_the_next_change(
    source: &sdk::Connection,
    db: &rusqlite::Connection,
    name: &str,
) {
    let known = source.native_negotiation().unwrap().unwrap();
    source
        .update(
            sdk::ConnectionUpdate::Quality { interval_ms: 500 },
            known.stream_revision,
            mutation(name),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    let limit = tokio::time::Instant::now() + Duration::from_secs(5);
    while let Some((waiting, _)) = target_commands(db).iter().find(|(_, a)| a.is_none()) {
        assert!(
            tokio::time::Instant::now() < limit,
            "the answer to {waiting} is still not saved"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
async fn exercise(recording_failure: bool) {
    exercise_with_journal(recording_failure, false).await;
}
async fn exercise_with_journal(recording_failure: bool, journal_catch_up: bool) {
    #[cfg(not(feature = "test-support"))]
    assert!(
        !journal_catch_up,
        "missed-hint fixture requires explicit test-support"
    );
    for algorithm in ["EdDSA", "ES256"] {
        let f = Fixture::with_native_end_scope(algorithm, 16).await;
        super::super::canonical_native_connections::ready_endpoint_with_capabilities(
            &f,
            vec!["audio".into(), "video".into()],
        )
        .await;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.extend([
            "stream.subscribe".into(),
            "stream.unsubscribe".into(),
            "connection.end".into(),
        ]);
        let receiver_config = super::super::canonical_native_connections::party_with_scope(
            &f,
            &f.peer.identity_id,
            191,
            vec!["audio".into(), "video".into()],
            scope,
        );
        let publisher = Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let room = publisher
            .create_conversation(
                vec![f.peer.identity_id.parse().unwrap()],
                ConversationPolicy::Persistent,
                mutation("selection-room"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        let recipient = room
            .refresh(options())
            .await
            .unwrap()
            .participants
            .into_iter()
            .find(|p| p.identity_id.as_str() == f.peer.identity_id)
            .unwrap()
            .id;
        let caps = json!({"audio":["g.711-mu"],"video":["vp8"]});
        let session = room
            .invite(
                "native-session".parse().unwrap(),
                vec![recipient],
                sdk::SessionMedium::VoiceVideo,
                "conference".into(),
                caps.clone(),
                mutation("selection-invite"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        let subscriber = Client::connect(receiver_config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let receiving_session = subscriber
            .conversation_by_id(room.id().clone())
            .session_by_id(session.id().clone());
        receiving_session
            .accept(
                caps,
                sdk::TopologyRevision::try_from(0).unwrap(),
                mutation("selection-accept"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        let source = session
            .offer_connection(
                "selection-source".parse().unwrap(),
                NonEmpty {
                    first: stream(
                        "selection-audio",
                        Medium::Audio,
                        Direction::Sendonly,
                        "g.711-mu",
                    ),
                    rest: vec![],
                },
                mutation("selection-source-offer"),
            )
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "SDK source offer: kind={:?},certainty={:?},problem={:?}",
                    e.kind, e.certainty, e.problem
                )
            })
            .wait(options())
            .await
            .unwrap()
            .value;
        let target = receiving_session
            .offer_connection(
                "selection-target".parse().unwrap(),
                NonEmpty {
                    first: stream(
                        "selection-monitor",
                        Medium::Audio,
                        Direction::Recvonly,
                        "g.711-mu",
                    ),
                    rest: vec![stream(
                        "selection-monitor-video",
                        Medium::Video,
                        Direction::Recvonly,
                        "vp8",
                    )],
                },
                mutation("selection-target-offer"),
            )
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "SDK target offer: kind={:?},certainty={:?},problem={:?}",
                    e.kind, e.certainty, e.problem
                )
            })
            .wait(options())
            .await
            .unwrap()
            .value;

        let participant = source.refresh(options()).await.unwrap().participant_id;
        let origin = target
            .subscribe(
                NonEmpty {
                    first: StreamSelector::Participant {
                        participant_id: participant.clone(),
                        kinds: None,
                    },
                    rest: vec![],
                },
                revision(1),
                mutation("future-sdk-selector"),
            )
            .await
            .unwrap();
        origin.wait(options()).await.unwrap();
        let before = target.native_negotiation().unwrap().unwrap();
        let audio = target.stream_by_id(
            before
                .streams
                .iter()
                .find(|s| s.medium == Medium::Audio && s.direction == Direction::Recvonly)
                .unwrap()
                .id
                .clone(),
        );
        let clock = tokio::time::Instant::now();
        audio_only(
            source.stream_by_id("selection-audio".parse().unwrap()),
            audio.clone(),
            0,
            clock,
            f.temp.path(),
        )
        .await;
        drain(&audio).await;
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        if recording_failure {
            refuse_target_results(&db, "isolated_sdk_future_record_failure");
        }
        let camera = session
            .offer_connection(
                "future-sdk-camera".parse().unwrap(),
                NonEmpty {
                    first: stream("selection-video", Medium::Video, Direction::Sendonly, "vp8"),
                    rest: vec![],
                },
                mutation("future-sdk-camera-offer"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        if recording_failure {
            let pending = observed(
                &target,
                Phase::AwaitingCompletion,
                before.stream_revision.get(),
            )
            .await;
            assert_eq!(
                target
                    .native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision,
                before.stream_revision
            );
            assert_eq!(
                pending
                    .operation(&subscriber)
                    .status(options())
                    .await
                    .unwrap()
                    .state,
                sdk::OperationState::Committing
            );
            let error = target
                .unsubscribe(
                    NonEmpty {
                        first: "selection-monitor-video".parse().unwrap(),
                        rest: vec![],
                    },
                    before.stream_revision,
                    mutation("future-sdk-competing"),
                )
                .await
                .err()
                .unwrap();
            assert_eq!(error.kind, sdk::ErrorKind::Conflict);
            assert_eq!(journal::mutations(&f, "future-sdk-competing"), 0);
            // A public read remains usable while the known native effect waits
            // for durable completion; it cannot adopt unrecorded new ports.
            origin.status(options()).await.unwrap();
            audio_only(
                source.stream_by_id("selection-audio".parse().unwrap()),
                audio.clone(),
                100,
                clock,
                f.temp.path(),
            )
            .await;
            assert_eq!(
                target
                    .native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision,
                before.stream_revision
            );
            drain(&audio).await;
            db.execute_batch("DROP TRIGGER isolated_sdk_future_record_failure")
                .unwrap();
            saved_with_the_next_change(&source, &db, "saved-after-future").await;
        }
        let status = observed(&target, Phase::Recorded, before.stream_revision.get() + 1).await;
        assert!(status.bindings_adopted);
        let operation = status.operation(&subscriber);
        let saved = operation.reference_json();
        let receipt = operation.wait(options()).await.unwrap().value;
        assert!(receipt.resources_changed);
        assert_eq!(
            receipt.stream_revision.get(),
            before.stream_revision.get() + 1
        );
        assert_eq!(
            receipt
                .bindings
                .as_ref()
                .unwrap()
                .iter()
                .find(|b| b.parameters.id.as_str() == "selection-video")
                .unwrap()
                .stream_generation,
            1
        );
        let camera_receive = target.stream_by_id("selection-video".parse().unwrap());
        let (_, captured) = tokio::join!(
            send(
                source.stream_by_id("selection-audio".parse().unwrap()),
                camera.stream_by_id("selection-video".parse().unwrap()),
                200,
                clock
            ),
            receive(audio.clone(), camera_receive.clone(), true)
        );
        media::decoded_audio(f.temp.path(), &captured.0);
        media::decoded_video(f.temp.path(), &captured.1.unwrap());
        // The device was asked once for these parameters.
        assert_eq!(
            command_facts(&db, status.key.operation_id.as_str()).issued,
            1
        );
        origin.wait(options()).await.unwrap();
        assert_eq!(
            target
                .native_negotiation()
                .unwrap()
                .unwrap()
                .stream_revision
                .get(),
            receipt.stream_revision.get()
        );
        let receiver_credential = receiver_config.credential.clone();
        let fresh = Client::connect(receiver_config, "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let recovered = fresh
            .restore(saved, fresh.operation_kinds().stream_reconcile)
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        assert!(recovered.connection.native_negotiation().unwrap().is_none());
        assert!(recovered
            .connection
            .native_reconciliation()
            .unwrap()
            .is_none());
        assert_eq!(recovered.stream_revision, receipt.stream_revision);
        #[cfg(feature = "test-support")]
        let mut journal = if journal_catch_up {
            let room = subscriber.conversation_by_id(room.id().clone());
            let mut initial = room.events(None, options());
            initial.snapshot().await.unwrap();
            let saved = initial.cursor().unwrap();
            initial.close().await.unwrap();
            let dropped = f
                .server
                .service
                .suppress_canonical_reconciliation_hints_for_test(target.id().as_str())
                .unwrap();
            Some((room.events(Some(saved), options()), dropped))
        } else {
            None
        };
        // The added voice counts as one step of the routing.
        let routed_revision = receipt.stream_revision.get() + 1;
        let known = target_commands(&db);
        assert!(known.iter().all(|(_, answer)| answer.is_some()));
        camera
            .end(
                200,
                "normal-clearing".into(),
                Some(revision(1)),
                mutation("future-sdk-camera-end"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        if recording_failure {
            refuse_target_results(&db, "isolated_sdk_route_record_failure");
        }
        // A second voice of the selected person needs only new routing: it
        // joins the sound that the receiver already takes.
        let voice = session
            .offer_connection(
                "future-sdk-voice".parse().unwrap(),
                NonEmpty {
                    first: stream(
                        "selection-voice",
                        Medium::Audio,
                        Direction::Sendonly,
                        "g.711-mu",
                    ),
                    rest: vec![],
                },
                mutation("future-sdk-voice-offer"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        if recording_failure {
            let limit = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let pending = target_commands(&db)
                    .iter()
                    .any(|(_, answer)| answer.is_none());
                if pending {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < limit,
                    "routing-only recording did not start"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                target
                    .native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision,
                receipt.stream_revision
            );
            audio_only(
                source.stream_by_id("selection-audio".parse().unwrap()),
                audio.clone(),
                400,
                clock,
                f.temp.path(),
            )
            .await;
            assert_eq!(
                target
                    .native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision,
                receipt.stream_revision,
                "hint must not outrun durable completion"
            );
            assert_eq!(
                target.native_reconciliation().unwrap().unwrap().key,
                status.key,
                "no routing observation before durable completion"
            );
            db.execute_batch("DROP TRIGGER isolated_sdk_route_record_failure")
                .unwrap();
            saved_with_the_next_change(&source, &db, "saved-after-route").await;
        }
        #[cfg(feature = "test-support")]
        if let Some((events, dropped)) = &mut journal {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
            while dropped.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "no committed routing hint was dropped"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                target.native_reconciliation().unwrap().unwrap().key,
                status.key,
                "dedicated hint was actually absent"
            );
            let (original, answer) = target_commands(&db).pop().unwrap();
            assert_ne!(original, status.key.operation_id.as_str());
            let answer = answer.unwrap();
            assert_eq!(answer["resources_changed"], false);
            assert_eq!(answer["stream_revision"], routed_revision);
            let record = operation_read(&f, &receiver_credential, room.id().as_str(), &original)
                .await
                .unwrap()
                .record_id;
            let record = json!(record);
            loop {
                let event = tokio::time::timeout_at(deadline, events.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                if event.operation_id.as_ref().map(sdk::OperationId::as_str)
                    == Some(original.as_str())
                    && event.data["data"]["record_id"] == record
                    && event.data["data"]["state"] == "completed"
                {
                    assert_eq!(
                        target
                            .native_reconciliation()
                            .unwrap()
                            .unwrap()
                            .key
                            .operation_id
                            .as_str(),
                        original
                    );
                    assert_eq!(events.cursor().as_ref(), Some(&event.cursor));
                    break;
                }
            }
        }
        let limit = tokio::time::Instant::now() + Duration::from_secs(8);
        let route = loop {
            if let Some(progress) = target.native_reconciliation().unwrap() {
                if progress.phase == Phase::Recorded
                    && progress.key != status.key
                    && target
                        .native_negotiation()
                        .unwrap()
                        .unwrap()
                        .stream_revision
                        .get()
                        == routed_revision
                {
                    break progress;
                }
            }
            if tokio::time::Instant::now() >= limit {
                eprintln!(
                    "Controlled routing journal state: {:?}",
                    target_commands(&db)
                );
            }
            assert!(
                tokio::time::Instant::now() < limit,
                "routing-only SDK journal sync missing: {:?}",
                target.native_reconciliation().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let routed = route
            .operation(&subscriber)
            .wait(options())
            .await
            .unwrap()
            .value;
        assert!(!routed.resources_changed);
        assert_eq!(routed.stream_revision.get(), routed_revision);
        operation.wait(options()).await.unwrap();
        assert_eq!(
            target
                .native_negotiation()
                .unwrap()
                .unwrap()
                .stream_revision,
            routed.stream_revision,
            "historical resource receipt must not rewind route-only counter"
        );
        let after = target
            .subscribe(
                NonEmpty {
                    first: StreamSelector::Participant {
                        participant_id: participant,
                        kinds: None,
                    },
                    rest: vec![],
                },
                routed.stream_revision,
                mutation("after-route-journal-sync"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        assert!(!after.resources_changed);
        assert_eq!(
            target
                .native_negotiation()
                .unwrap()
                .unwrap()
                .stream_revision,
            after.stream_revision
        );
        drain(&audio).await;
        drain(&camera_receive).await;
        let (_, absent) = tokio::join!(
            audio_only(
                source.stream_by_id("selection-audio".parse().unwrap()),
                audio.clone(),
                600,
                clock,
                f.temp.path()
            ),
            camera_receive.receive_packet(RequestOptions::new(Duration::from_millis(450)).unwrap())
        );
        assert!(matches!(absent,Err(e) if e.kind==sdk::ErrorKind::Deadline));
        drop(voice);
        // Withdrawing the camera changed nothing the receiver had asked for,
        // so the one new command is the one that added the voice.
        assert_eq!(target_commands(&db).len(), known.len() + 2);
        assert_eq!(
            command_facts(&db, route.key.operation_id.as_str()).issued,
            1
        );
        eprintln!("SDK route-only journal {algorithm}, recording_failure={recording_failure}, journal_catch_up={journal_catch_up}, old={}, new={}, no new parameters, continued decoded audio, no camera, one effect",receipt.stream_revision.get(),routed.stream_revision.get());
        eprintln!("SDK automatic reconciliation {algorithm}, recording_failure={recording_failure}, generation={}, revision={}, one effect, decoded audio/video",receipt.connection_generation,receipt.stream_revision.get());
        #[cfg(feature = "test-support")]
        if let Some((events, dropped)) = &mut journal {
            assert!(dropped.load(std::sync::atomic::Ordering::Relaxed) > 0);
            events.close().await.unwrap();
        }
        fresh.close(options()).await.unwrap();
        subscriber.close(options()).await.unwrap();
        publisher.close(options()).await.unwrap();
        f.server.shutdown().await.unwrap();
    }
}
#[tokio::test]
async fn public_sdk_future_publication_automatically_checks_journal_and_decodes_both_ends_media() {
    exercise(false).await;
}
#[tokio::test]
async fn public_sdk_automatic_reconciliation_waits_for_durable_capture_and_recovers_one_effect() {
    exercise(true).await;
}
#[cfg(feature = "test-support")]
#[tokio::test]
async fn public_sdk_missed_routing_hint_resumes_durable_events_checks_original_record_and_keeps_decoded_audio(
) {
    for recording_failure in [false, true] {
        exercise_with_journal(recording_failure, true).await;
    }
}
