//! Actual both-ends SDK selection, original-result recovery and decoded A/V.
pub(super) use super::selection_packets::{drain, receive, revision, send, stream};
use super::*;
use sdk::{Direction, Medium, StreamSelector};
fn selectors() -> NonEmpty<StreamSelector> {
    NonEmpty {
        first: StreamSelector::Stream("selection-audio".parse().unwrap()),
        rest: vec![StreamSelector::Stream("selection-video".parse().unwrap())],
    }
}
async fn exercise(recording_failure: bool) {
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
                    rest: vec![stream(
                        "selection-video",
                        Medium::Video,
                        Direction::Sendonly,
                        "vp8",
                    )],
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
        let before = target.native_negotiation().unwrap().unwrap();
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        if recording_failure {
            crate::canonical_native_connections::refuse_fact(
                &db,
                "isolated_selection_record_failure",
                "selection-start",
                "$.change.Device.Result",
            );
        }
        let original = target
            .subscribe(selectors(), revision(1), mutation("selection-start"))
            .await
            .unwrap();
        let saved = original.reference_json();
        if recording_failure {
            assert_eq!(
                original.status(options()).await.unwrap().state,
                sdk::OperationState::Committing
            );
            assert_eq!(
                target
                    .native_negotiation()
                    .unwrap()
                    .unwrap()
                    .stream_revision,
                before.stream_revision
            );
            let error = target
                .subscribe(selectors(), revision(1), mutation("selection-busy"))
                .await
                .err()
                .unwrap();
            assert_eq!(error.kind, sdk::ErrorKind::Conflict);
            assert_eq!(journal::mutations(&f, "selection-busy"), 0);
            db.execute_batch("DROP TRIGGER isolated_selection_record_failure")
                .unwrap();
            // Any saved command wakes the waiting result; no timer does.
            let current = session.refresh(options()).await.unwrap();
            let participant_id = source.refresh(options()).await.unwrap().participant_id;
            session
                .update(
                    sdk::SessionUpdate::RoleChange {
                        participant_id,
                        role: "speaker".into(),
                    },
                    current.topology_revision,
                    mutation("saved-after-selection"),
                )
                .await
                .unwrap()
                .wait(options())
                .await
                .unwrap();
        }
        let receipt = original.wait(options()).await.unwrap().value;
        assert_eq!(receipt.stream_revision.get(), 2);
        assert!(receipt.resources_changed);
        assert!(receipt.bindings.is_some());
        let local = target.native_negotiation().unwrap().unwrap();
        assert_eq!(local.stream_revision.get(), 2);
        let audio = target.stream_by_id(
            local
                .streams
                .iter()
                .find(|s| {
                    s.medium == Medium::Audio
                        && matches!(s.direction, Direction::Recvonly | Direction::Sendrecv)
                })
                .unwrap()
                .id
                .clone(),
        );
        let video = target.stream_by_id(
            local
                .streams
                .iter()
                .find(|s| s.id.as_str() == "selection-video")
                .unwrap()
                .id
                .clone(),
        );
        let source_audio = source.stream_by_id("selection-audio".parse().unwrap());
        let source_video = source.stream_by_id("selection-video".parse().unwrap());
        let clock = tokio::time::Instant::now();
        let (_, received) = tokio::join!(
            send(source_audio.clone(), source_video.clone(), 0, clock),
            receive(audio.clone(), video.clone(), true)
        );
        let loud = media::decoded_audio(f.temp.path(), &received.0);
        let pixels = media::decoded_video(f.temp.path(), &received.1.unwrap());
        let stop = target
            .unsubscribe(
                NonEmpty {
                    first: "selection-video".parse().unwrap(),
                    rest: vec![],
                },
                revision(2),
                mutation("selection-stop-video"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        assert!(!stop.resources_changed);
        assert_eq!(stop.stream_revision.get(), 3);
        drain(&audio).await;
        drain(&video).await;
        let (_, received) = tokio::join!(
            send(source_audio.clone(), source_video.clone(), 100, clock),
            receive(audio.clone(), video.clone(), false)
        );
        media::decoded_audio(f.temp.path(), &received.0);
        let noop = target
            .unsubscribe(
                NonEmpty {
                    first: "selection-video".parse().unwrap(),
                    rest: vec![],
                },
                revision(3),
                mutation("selection-stop-again"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        assert_eq!(noop.stream_revision.get(), 3);
        let participant = source.refresh(options()).await.unwrap().participant_id;
        let restart = target
            .subscribe(
                NonEmpty {
                    first: StreamSelector::Participant {
                        participant_id: participant,
                        kinds: Some(NonEmpty {
                            first: Medium::Video,
                            rest: vec![],
                        }),
                    },
                    rest: vec![],
                },
                revision(3),
                mutation("selection-restore-video"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        assert!(!restart.resources_changed);
        assert_eq!(restart.stream_revision.get(), 4);
        drain(&audio).await;
        let (_, received) = tokio::join!(
            send(source_audio, source_video, 200, clock),
            receive(audio, video, true)
        );
        media::decoded_audio(f.temp.path(), &received.0);
        media::decoded_video(f.temp.path(), &received.1.unwrap());
        let restored = subscriber
            .restore(saved.clone(), subscriber.operation_kinds().stream_subscribe)
            .unwrap();
        assert_eq!(
            restored
                .wait(options())
                .await
                .unwrap()
                .value
                .stream_revision
                .get(),
            2
        );
        assert_eq!(
            target
                .native_negotiation()
                .unwrap()
                .unwrap()
                .stream_revision
                .get(),
            4
        );
        let replay = target
            .subscribe(selectors(), revision(1), mutation("selection-start"))
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        assert_eq!(replay.stream_revision.get(), 2);
        assert_eq!(
            target
                .native_negotiation()
                .unwrap()
                .unwrap()
                .stream_revision
                .get(),
            4
        );
        let fresh = Client::connect(receiver_config, "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let historical = fresh
            .restore(saved, fresh.operation_kinds().stream_subscribe)
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        assert!(historical
            .connection
            .native_negotiation()
            .unwrap()
            .is_none());
        fresh.close(options()).await.unwrap();
        assert_eq!(journal::mutations(&f, "selection-start"), 1);
        let kept = journal::changes(&f, "selection-start");
        let attempts = kept.iter().filter(|c| !c["Issue"].is_null()).count();
        let answers: Vec<_> = kept
            .iter()
            .map(|c| &c["Device"]["Result"])
            .filter(|r| !r.is_null())
            .collect();
        assert_eq!(attempts, 1, "{kept:?}");
        assert_eq!(answers.len(), 1, "{kept:?}");
        assert_eq!(answers[0]["state"], "Succeeded");
        println!("SDK selection media {algorithm}: both SDK peers, decoded audio loud={loud},video pixels={pixels},unsubscribe absence,route restoration,noop,replay one effect,recording_failure={recording_failure}");
        source
            .end(
                1000,
                "selection source done".into(),
                None,
                mutation("selection-source-end"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        target
            .end(
                1000,
                "selection target done".into(),
                None,
                mutation("selection-target-end"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        subscriber.close(options()).await.unwrap();
        publisher.close(options()).await.unwrap();
        f.server.shutdown().await.unwrap();
        println!("SDK selection {algorithm}: both SDK peers, decoded audio loud={loud},video pixels={pixels},resource and routing commits,unsubscribe silence,noop,restoration,replay one effect,recording_failure={recording_failure}");
    }
}
#[tokio::test]
async fn public_sdk_selections_both_ends_decode_audio_video_and_preserve_route_only_recovery() {
    exercise(false).await;
}
#[tokio::test]
async fn public_sdk_selection_recording_failure_keeps_old_parameters_and_recovers_one_commit() {
    exercise(true).await;
}
