//! Original signed replacement with a real Core commit paused before metadata.
//! These are behavior controls, not a 60-second quality qualification.
use super::*;
// A diagnostic refusal must not replace or weaken the original probe verdict.
// Codes: 1 = retained-ID query; 2 = metadata busy; 3 = unavailable exact owner.
pub(super) struct PausedAudioDiagnostic(
    std::result::Result<rvoip_core::staged_streams::audio_diagnostic::AudioDiagnostics, u8>,
);
impl PausedAudioDiagnostic {
    pub(super) fn arm(f: &Fixture, retained: std::result::Result<&str, u8>, target: &str) -> Self {
        Self(retained.and_then(|retained| {
            f.server
                .service
                .canonical_paused_audio_diagnostic_for_test(retained, target)
                .map_err(|error| if error.code == "authority-busy" { 2 } else { 3 })
        }))
    }
}
impl Drop for PausedAudioDiagnostic {
    fn drop(&mut self) {
        let snapshot = match &self.0 {
            Ok(observation) => {
                serde_json::json!({"armed":true,"observation":observation.snapshot()})
            }
            Err(code) => serde_json::json!({"armed":false,"refusal_code":code}),
        };
        if let Ok(snapshot) = serde_json::to_string(&snapshot) {
            use std::io::Write;
            let _ = writeln!(std::io::stderr(), "G6_PAUSED_AUDIO_DIAGNOSTIC {snapshot}");
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub(in super::super) enum Case {
    Duplex,
    OrdinaryAlias,
    Writer,
    Lock,
    LockRevoke,
    LockRevokeStayed,
    SavedLate,
    EndedUnsaved,
    Revoke,
    Retire,
    Expire,
    Video,
}
async fn exercise(case: Case) {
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
        ActivationAudit::Continuation(case),
    )
    .await;
}
#[tokio::test]
async fn production_unpaused_replacement_continuation_fixture_control() {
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
        ActivationAudit::None,
    )
    .await;
}
#[tokio::test]
async fn production_paused_replacement_projection_keeps_explicit_video_transfer_gates() {
    exercise_replacement_with_av_transfer(
        true,
        true,
        false,
        true,
        false,
        Some("EdDSA"),
        false,
        Some((false, false, false)),
        false,
        true,
        ActivationAudit::Continuation(Case::Video),
        true,
    )
    .await;
}
#[tokio::test]
async fn production_paused_replacement_projection_keeps_original_duplex() {
    exercise(Case::Duplex).await;
}
#[tokio::test]
async fn production_native_replacement_reuses_pending_audio_snapshot_at_ordinary_promotion() {
    exercise(Case::OrdinaryAlias).await;
}

#[tokio::test]
async fn production_paused_replacement_projection_writer_preserves_native_duplex() {
    exercise_replacement_with_av_transfer(
        true,
        true,
        false,
        true,
        false,
        Some("EdDSA"),
        false,
        Some((false, false, false)),
        false,
        true,
        ActivationAudit::Continuation(Case::Writer),
        true,
    )
    .await;
}
/// Someone changing the conversation holds its write authority. Audio that is
/// already running must not wait for them.
#[tokio::test]
async fn production_replacement_audio_runs_while_the_conversation_is_locked() {
    exercise(Case::Lock).await;
}

/// The same with a camera in the move. The voice must not depend on it.
#[tokio::test]
async fn production_replacement_audio_with_video_runs_while_the_conversation_is_locked() {
    exercise_replacement_with_av_transfer(
        true,
        true,
        false,
        true,
        false,
        Some("EdDSA"),
        false,
        Some((false, false, false)),
        false,
        true,
        ActivationAudit::Continuation(Case::Lock),
        true,
    )
    .await;
}
/// The moved device's sign-in is revoked while somebody still holds the
/// conversation. Its sound stops at once, both ways: the revocation does
/// not wait for the holder, and neither does the end of its connection.
#[tokio::test]
async fn production_replacement_audio_stops_at_a_revocation_while_the_conversation_is_locked() {
    exercise(Case::LockRevoke).await;
}
/// The sign-in of the person who stayed is revoked while somebody still
/// holds the conversation. That person's device says so itself at once,
/// which is what the sound towards it asks.
#[tokio::test]
async fn production_replacement_audio_stops_when_the_one_who_stayed_is_revoked_under_the_lock() {
    exercise(Case::LockRevokeStayed).await;
}
/// The server's own save of the move finds the database in use for two and
/// a half seconds. That is shorter than the time one save waits for the
/// database, so the save is not refused, it only waits, and the move
/// completes by itself. A save that was refused is not this test's subject.
#[tokio::test]
async fn production_replacement_completes_by_itself_once_its_late_save_is_let_in() {
    exercise(Case::SavedLate).await;
}
/// The voice of the moved person ends between the switch and its save. Until
/// the save the switch itself refuses that voice: the ordinary route knows
/// the new device only from the saved move on.
#[tokio::test]
async fn production_replacement_keeps_deciding_an_ended_voice_until_the_move_is_saved() {
    exercise(Case::EndedUnsaved).await;
}
#[tokio::test]
async fn production_paused_replacement_projection_target_revocation_refuses_without_old_revival() {
    exercise(Case::Revoke).await;
}
#[tokio::test]
async fn production_paused_replacement_projection_actual_target_retirement_cannot_resume() {
    exercise(Case::Retire).await;
}
#[tokio::test]
async fn production_paused_replacement_projection_original_target_grant_expiry_stops_without_replay(
) {
    exercise(Case::Expire).await;
}

pub(in super::super) async fn paused(
    f: &Fixture,
    cid: &str,
    candidate: &str,
    credential: &str,
    controller: &mut CanonicalHttpClient,
    target_credential: &str,
    command: &TransitionCommand,
    peers: &mut Vec<Peer>,
    case: Case,
    video: Option<(u16, u16, u16, u16)>,
    original_video_sequence: &mut u16,
    pause: connect_service::canonical_media_projection_fixture::ReplacementProjectionPause,
    original: super::pre_core::Originals,
    mut preparation_video_tail: Option<&mut decoded_readiness::VideoTail>,
) -> (bool, Vec<std::sync::Weak<dyn std::any::Any + Send + Sync>>) {
    tokio::time::timeout(Duration::from_secs(5), pause.entered())
        .await
        .expect("original worker did not reach physical-commit/projection boundary");
    let current = status(f, credential, &command.operation_id).await;
    // The physical cut is recorded before it is sent, and its result is not in.
    assert_eq!(current.state, OperationState::Committing);
    assert!(current.result.is_none());
    let effects = current.effects.clone();
    let owners = pause.owners();
    assert!(owners.len() >= 2 && owners.iter().all(|owner| owner.strong_count() > 0));
    let old = original.source.runtime_connection_id();
    let target = original.target.clone();
    let retained = original.retained.runtime_connection_id();
    let target_expiry = f
        .server
        .store
        .authenticate(target_credential)
        .unwrap()
        .expires_at;
    let left = pause.deadline() - tokio::time::Instant::now();
    let projection_expiry = chrono::Utc::now().timestamp() + left.as_secs() as i64;
    let session = f
        .server
        .service
        .canonical_session_metadata_for_test("native-session")
        .unwrap();
    {
        let s = session.read().unwrap();
        assert!(
            !s.connections
                .contains_key(&rvoip_core::ids::ConnectionId::from_string(old)),
            "old Core route must actually be retired"
        );
        assert!(
            s.connections
                .contains_key(&rvoip_core::ids::ConnectionId::from_string(target.clone())),
            "target must be the actual Core owner"
        );
    }
    let audio_diagnostic =
        matches!(case, Case::Duplex).then(|| PausedAudioDiagnostic::arm(f, Ok(retained), &target));
    unpublished(f, candidate, &current.record_id);
    peers[1].live = false;
    // Qualified BEFORE witness: the original live generation moved while the
    // journal has no Ready. Exact marked PCM must reach both actual endpoints.
    let original_preparation = peers[2].client.native_replacement_readiness().unwrap();
    let public_before_projection = probe_sequences_with_video(
        peers,
        0,
        &[2],
        "paused-original-move-retained-to-target",
        true,
        preparation_video_tail.as_deref_mut().map(|tail| (2, tail)),
    )
    .await;
    assert!(
        public_before_projection
            .iter()
            .filter(|v| v.receiver == 2 && v.non_silent && v.decoded_samples == 160)
            .count()
            > 10
    );
    probe_sequences_with_video(
        peers,
        2,
        &[0],
        "paused-original-move-target-to-retained",
        false,
        preparation_video_tail.as_deref_mut().map(|tail| (2, tail)),
    )
    .await;
    if matches!(case, Case::Video) {
        let (original_publisher, replacement_publisher, retained_receiver, replacement_receiver) =
            video.expect("actual declared video transfer");
        let (retained, rest) = peers.split_at_mut(1);
        assert_vp8_routes_from(
            &rest[1].client,
            &mut retained[0].client,
            replacement_publisher,
            retained_receiver,
            20,
        )
        .await;
        assert_vp8_routes_from(
            &retained[0].client,
            &mut rest[1].client,
            original_publisher,
            replacement_receiver,
            *original_video_sequence,
        )
        .await;
        *original_video_sequence = original_video_sequence.wrapping_add(29);
        av::drain_exercised_video(&mut retained[0], retained_receiver).await;
        av::drain_exercised_video(&mut rest[1], replacement_receiver).await;
        // Encoded VP8 routing proves the policy/gate boundary only. Native
        // decoded-keyframe readiness is a separate SDK preparation assertion.
        unpublished(f, candidate, &current.record_id);
    }
    if matches!(case, Case::Writer) {
        let held = lock_conversation(f, cid).await;
        let sql = rusqlite::Connection::open(&f.config.database).unwrap();
        sql.execute_batch("BEGIN IMMEDIATE").unwrap();
        // Release the real final Ready worker into the held SQL/authority.
        // Assert on the same physical routes after its old metadata retry
        // allowance and the original preparation reservation both elapse.
        pause.release();
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
        let remaining = projection_expiry.saturating_sub(chrono::Utc::now().timestamp());
        assert!((0..=35).contains(&remaining));
        tokio::time::sleep(Duration::from_secs((remaining as u64 + 1).max(6))).await;
        assert!(chrono::Utc::now().timestamp() >= projection_expiry);
        probe(peers, 0, &[2], "held-writer-retained-to-selected-target").await;
        probe(peers, 2, &[0], "held-writer-selected-publisher-to-retained").await;
        let (original_publisher, replacement_publisher, retained_receiver, replacement_receiver) =
            video.expect("the focused writer witness requires actual signed video transfer");
        av::drain_exercised_video(&mut peers[0], retained_receiver).await;
        av::drain_exercised_video(&mut peers[2], replacement_receiver).await;
        let (retained, rest) = peers.split_at_mut(1);
        let outbound = assert_vp8_routes_from(
            &rest[1].client,
            &mut retained[0].client,
            replacement_publisher,
            retained_receiver,
            20,
        )
        .await;
        let inbound = assert_vp8_routes_from(
            &retained[0].client,
            &mut rest[1].client,
            original_publisher,
            replacement_receiver,
            *original_video_sequence,
        )
        .await;
        decoded_readiness::verify_received_fixture_pixels(&outbound).await;
        decoded_readiness::verify_received_fixture_pixels(&inbound).await;
        *original_video_sequence = original_video_sequence.wrapping_add(29);
        // The genuine VP8 decoder returns once its requested frame is complete;
        // the exercised sender can still have later fragments queued. Keep the
        // exact negotiated video handles through this AV-to-audio fixture
        // boundary instead of handing those packets to an audio-only probe.
        // This drain earns no decode or continuity credit and rejects unknown
        // handles, just like the explicit-video continuation case above.
        av::drain_exercised_video(&mut retained[0], retained_receiver).await;
        av::drain_exercised_video(&mut rest[1], replacement_receiver).await;
        unpublished(f, candidate, &current.record_id);
        sql.execute_batch("ROLLBACK").unwrap();
        drop(held);
        // Another process's hold of the database gives the server no release
        // to wait for, and every deadline of the save has passed. Such a
        // save waits for the journal's next write; its owner's repeat of
        // the same command is one.
        controller.transition(command.clone()).await.unwrap();
    }
    if matches!(case, Case::SavedLate) {
        const HELD: Duration = Duration::from_millis(2500);
        let store = f.server.store.clone();
        let (taken, holds) = tokio::sync::oneshot::channel();
        let writer = tokio::task::spawn_blocking(move || {
            store.with_exclusive_sql_held_for_test(|| {
                taken.send(()).unwrap();
                std::thread::sleep(HELD);
            })
        });
        holds.await.unwrap();
        pause.release();
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
        writer.await.unwrap().unwrap();
        // No command is repeated: the save waited inside its one attempt.
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let record = status(f, credential, &command.operation_id).await;
            if record.state == OperationState::Completed {
                assert_eq!(record.record_id, current.record_id);
                assert!(record
                    .effects
                    .iter()
                    .all(|e| e.attempt == 1 && e.submission_generation == 1));
                break;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "the move did not complete after its late save was let in: {record:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        probe(peers, 0, &[2], "saved-late-retained-to-moved").await;
        probe(peers, 2, &[0], "saved-late-moved-to-retained").await;
        return (false, owners);
    }
    if matches!(case, Case::EndedUnsaved) {
        let store = f.server.store.clone();
        let (taken, holds) = tokio::sync::oneshot::channel();
        let (save, held) = std::sync::mpsc::channel();
        let writer = tokio::task::spawn_blocking(move || {
            store.with_exclusive_sql_held_for_test(|| {
                taken.send(()).unwrap();
                // Shorter than one save waits for the database.
                let _ = held.recv_timeout(Duration::from_millis(2500));
            })
        });
        holds.await.unwrap();
        pause.release();
        // The Session publishes the move before anything is saved.
        let (moved, kept) = (candidate, original.retained.connection_id());
        let service = &f.server.service;
        tokio::time::timeout(Duration::from_secs(2), async {
            while !matches!(
                service.native_audio_pair_for_test(moved, kept),
                Some((Some(_), Some(_)))
            ) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the Session did not publish the move");
        let voice = |from: &str, to: &str| service.switch_answers_voice_for_test(from, to);
        assert_eq!(voice(moved, kept), [Some(true); 2]);
        service.end_voice_in_session_for_test(moved);
        let unsaved = [voice(moved, kept), voice(kept, moved)];
        // Still nothing saved: the database was held for all of it.
        assert!(!writer.is_finished(), "the save was let in too early");
        save.send(()).unwrap();
        writer.await.unwrap().unwrap();
        assert_eq!(
            unsaved,
            [[Some(false); 2], [Some(true); 2]],
            "before the save"
        );
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        while status(f, credential, &command.operation_id).await.state != OperationState::Completed
        {
            assert!(
                tokio::time::Instant::now() < until,
                "the move did not complete after its save was let in"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // From the saved move on the lost direction is the ordinary route's.
        assert_eq!(voice(moved, kept), [None; 2], "after the save");
        assert_eq!(voice(kept, moved), [Some(true); 2]);
        return (true, owners);
    }
    if matches!(case, Case::Revoke) {
        let sql = rusqlite::Connection::open(&f.config.database).unwrap();
        sql.execute_batch("CREATE TRIGGER fixture_delayed_ready BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=12 AND NEW.terminal=1 BEGIN SELECT RAISE(ABORT,'controlled Ready receipt outage'); END;").unwrap();
        pause.release();
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(6)).await;
        unpublished(f, candidate, &current.record_id);
        probe(
            peers,
            0,
            &[2],
            "receipt-outage-duplex-before-explicit-revoke",
        )
        .await;
        let admin = f.server.store.authenticate(&f.admin).unwrap();
        let key = f
            .server
            .store
            .authenticate(target_credential)
            .unwrap()
            .credential_id;
        let store = f.server.store.clone();
        tokio::task::spawn_blocking(move || store.revoke(&admin, &key))
            .await
            .unwrap()
            .unwrap();
        sql.execute_batch("DROP TRIGGER fixture_delayed_ready")
            .unwrap();
        // The unwritten receipt waits for the journal's next write, not for a
        // timer. Its owner's repeat of the same command also wakes it.
        controller.transition(command.clone()).await.unwrap();
        // The live sender has no new target authority. Both endpoints may close;
        // original generation retirement is independently verified after resume.
    } else if matches!(case, Case::Retire) {
        assert_eq!(peers.len(), 3);
        let retired = peers.pop().expect("original owned target");
        // The fixture label remains provisional until journal completion.
        // Bind this same physical reader to its already verified signed
        // preparation, then retire the actual owner while projection is paused.
        let readiness = retired.client.native_replacement_readiness().unwrap();
        assert_eq!(readiness.connection_id(), Some(candidate));
        assert_eq!(readiness.record_id(), current.record_id);
        assert_eq!(
            readiness.operation_id(),
            Some(command.operation_id.as_str())
        );
        retired.client.shutdown().await.unwrap();
        let until = tokio::time::Instant::now() + Duration::from_secs(3);
        let target = rvoip_core::ids::ConnectionId::from_string(target.clone());
        while session.read().unwrap().connections.contains_key(&target) {
            assert!(
                tokio::time::Instant::now() < until,
                "actual target Core retirement did not join"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let stopped = matches!(case, Case::Revoke | Case::Retire | Case::Expire);
    if matches!(case, Case::Expire) {
        // Actual original target credential/key expiry, no clock injection or
        // renewed grant. The original movement was already completed in Core.
        assert!(
            target_expiry < projection_expiry,
            "the original target grant must expire inside the original preparation deadline"
        );
        assert!(
            futures_util::FutureExt::now_or_never(pause.left()).is_none(),
            "the original projection pause already ended before the expiry witness"
        );
        let remaining = target_expiry.saturating_sub(chrono::Utc::now().timestamp());
        assert!(
            (0..=120).contains(&remaining),
            "fixture original deadline is not bounded"
        );
        tokio::time::sleep(Duration::from_secs(remaining.max(0) as u64 + 1)).await;
        let now = chrono::Utc::now().timestamp();
        assert!(now >= target_expiry && now < projection_expiry);
        assert!(
            futures_util::FutureExt::now_or_never(pause.left()).is_none(),
            "the expiry witness must precede the unchanged projection-pause deadline"
        );
    }
    if !matches!(case, Case::Writer | Case::Revoke) {
        unpublished(f, candidate, &current.record_id);
    }
    if !matches!(case, Case::Expire | Case::Writer | Case::Revoke) {
        assert_eq!(
            status(f, credential, &command.operation_id).await.effects,
            effects,
            "paused metadata must not replay the original movement"
        );
    }
    drop(audio_diagnostic);
    if matches!(case, Case::OrdinaryAlias) {
        // The move becomes an ordinary connection while someone is talking.
        // Its audio may not depend on a Store read made at that moment.
        let talk = tokio::time::Instant::now();
        let promoted = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            pause.release();
            pause.left().await;
            talk.elapsed()
        };
        let (across, switched) = tokio::join!(
            heard(peers, 0, 2, "audio-across-ordinary-promotion"),
            promoted
        );
        // The talk lasts two seconds. Half a second of it, at least, has to
        // come after the switch.
        assert!(
            switched < Duration::from_millis(1_500),
            "the switch took until {switched:?}, too late for this talk"
        );
        // A switch may cut 100 ms, the limit that `replace_audio_probe` has for
        // a device move. The talk before it shows what this machine loses
        // without one.
        let before = public_before_projection
            .iter()
            .filter(|frame| frame.receiver == 2)
            .map(|frame| frame.number)
            .collect::<Vec<_>>();
        let (before, across) = (losses(&before, 0), losses(&across, 25));
        assert!(
            across.longest <= 5 && across.total <= 10,
            "promotion: {across:?}, the talk before it: {before:?}"
        );
    }
    pause.release();
    tokio::time::timeout(Duration::from_secs(2), pause.left())
        .await
        .unwrap();
    if !stopped {
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        let completed = loop {
            let record = status(f, credential, &command.operation_id).await;
            if record.state == OperationState::Completed {
                break record;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "same original projection did not complete"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        if matches!(case, Case::LockRevokeStayed) {
            // The sign-in that the device of the person who stayed uses.
            let (key, _) = f
                .server
                .store
                .held_signer_for_test(&original.retained)
                .unwrap();
            let held = lock_conversation(f, cid).await;
            let to_moved = heard(peers, 0, 2, "locked-retained-to-moved").await;
            let from_moved = heard(peers, 2, 0, "locked-moved-to-retained").await;
            assert!(
                to_moved.len() > 50 && from_moved.len() > 50,
                "audio waited for the conversation's lock: {} and {}",
                to_moved.len(),
                from_moved.len()
            );
            assert_eq!(original.retained.session_offer_live(), Some(true));
            let store = f.server.store.clone();
            let admin = store.authenticate(&f.admin).unwrap();
            let from = tokio::time::Instant::now();
            let revoked = tokio::task::spawn_blocking(move || store.revoke(&admin, &key));
            tokio::time::timeout(Duration::from_secs(1), revoked)
                .await
                .expect("the revocation waited for the conversation's lock")
                .unwrap()
                .unwrap();
            // The device's own answer is what the sound towards the person
            // who stayed asks for each packet. It is read with the lock
            // still held. The server also ends that person's connection, so
            // nothing can be counted at their device afterwards.
            assert_eq!(
                original.retained.session_offer_live(),
                Some(false),
                "the revoked person's device still says it is live under the lock"
            );
            eprintln!("revoked under the lock after {:?}", from.elapsed());
            let stayed = &mut peers[0].client;
            tokio::time::timeout(Duration::from_secs(1), async {
                while stayed.receive_native_media_datagram().await.is_ok() {}
            })
            .await
            .expect("the revoked person stayed connected while the lock was held");
            eprintln!("connection ended under the lock after {:?}", from.elapsed());
            drop(held);
            return (true, owners);
        }
        if matches!(case, Case::LockRevoke) {
            let held = lock_conversation(f, cid).await;
            let to_moved = heard(peers, 0, 2, "locked-retained-to-moved").await;
            let from_moved = heard(peers, 2, 0, "locked-moved-to-retained").await;
            assert!(
                to_moved.len() > 50 && from_moved.len() > 50,
                "audio waited for the conversation's lock: {} and {}",
                to_moved.len(),
                from_moved.len()
            );
            let store = f.server.store.clone();
            let admin = store.authenticate(&f.admin).unwrap();
            let key = store.authenticate(target_credential).unwrap().credential_id;
            let from = tokio::time::Instant::now();
            let revoked = tokio::task::spawn_blocking(move || store.revoke(&admin, &key));
            tokio::time::timeout(Duration::from_secs(1), revoked)
                .await
                .expect("the revocation waited for the conversation's lock")
                .unwrap()
                .unwrap();
            // The server ends the revoked device's connection itself, and
            // does so under the lock: nothing more arrives there and nothing
            // more can be sent from there.
            let moved = &mut peers[2].client;
            tokio::time::timeout(Duration::from_secs(1), async {
                while moved.receive_native_media_datagram().await.is_ok() {}
            })
            .await
            .expect("the revoked device stayed connected while the lock was held");
            eprintln!("connection ended under the lock after {:?}", from.elapsed());
            assert!(
                moved.send_native_media_datagram(&[0; 12]).is_err(),
                "the revoked device could still send while the lock was held"
            );
            drop(held);
            return (true, owners);
        }
        if matches!(case, Case::Lock) {
            // Count first and judge last, so a failure names each silent
            // direction and still shows that audio returns with the lock.
            let held = lock_conversation(f, cid).await;
            let to_moved = heard(peers, 0, 2, "locked-retained-to-moved").await;
            let from_moved = heard(peers, 2, 0, "locked-moved-to-retained").await;
            drop(held);
            probe(peers, 0, &[2], "unlocked-retained-to-moved").await;
            probe(peers, 2, &[0], "unlocked-moved-to-retained").await;
            assert!(
                to_moved.len() > 50 && from_moved.len() > 50,
                "audio waited for the conversation's lock: {} frames reached the moved device \
                 and {} came from it",
                to_moved.len(),
                from_moved.len()
            );
        }
        let boundary = original_preparation
            .activation_from_completed(&serde_json::to_value(&completed).unwrap())
            .unwrap();
        if let Some(tail) = preparation_video_tail.as_deref_mut() {
            let (private, public) = tail.finish(&boundary).expect(
                "every buffered video fragment must match the final original activation cut",
            );
            eprintln!("original negotiated video demultiplexed: private_packets={private} public_membership_packets={public}; no audio or decoded public-video credit");
        }
        let connect_protocol::replacement_activation::NativeActivationAudience::Public { streams } =
            boundary.audience
        else {
            panic!("public original move has no public native cut")
        };
        let cut = streams
            .iter()
            .find(|v| v.stream_id == original_preparation.audio().stream_id)
            .unwrap();
        // The retained speaker also supplies genuine private preparation PCM.
        // Classify buffered output using the exact completed sequence cut.
        // Only public packets earn credit for post-cut playback.
        let (mut private, mut public) = (0usize, 0usize);
        let (mut private_bounds, mut public_bounds) = (None::<(u32, u32)>, None::<(u32, u32)>);
        for packet in public_before_projection
            .iter()
            .filter(|v| v.receiver == 2 && v.non_silent)
        {
            assert_eq!(packet.handle, cut.stream_local_id);
            assert_eq!(packet.decoded_samples, 160);
            let (count, bounds) = match cut.membership(packet.sequence).unwrap() {
                connect_protocol::replacement_activation::SequenceMembership::Private => {
                    (&mut private, &mut private_bounds)
                }
                connect_protocol::replacement_activation::SequenceMembership::Public => {
                    (&mut public, &mut public_bounds)
                }
            };
            *count += 1;
            *bounds = Some(match *bounds {
                Some((low, high)) => (low.min(packet.sequence), high.max(packet.sequence)),
                None => (packet.sequence, packet.sequence),
            });
        }
        eprintln!(
            "original negotiated audio demultiplexed: {}",
            json!({
                "stream_local_id": cut.stream_local_id,
                "public_sequence_floor": cut.public_sequence_floor,
                "private_decoded_frames": private,
                "public_decoded_frames": public,
                "private_sequence_bounds": private_bounds,
                "public_sequence_bounds": public_bounds,
                "decoded_samples_per_frame": 160,
                "private_public_credit": 0,
            })
        );
        assert!(public > 10,
            "too few actual decoded Public PCM frames at the original cut: public={public}, private={private}, floor={}",
            cut.public_sequence_floor);
        let replay = status(f, credential, &command.operation_id).await;
        assert_eq!(
            replay.result, completed.result,
            "original completed cut is immutable without a new IO observation"
        );
    }
    if stopped {
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let record = status(f, credential, &command.operation_id).await;
            if record.state == OperationState::Completed {
                stopped_without_ready(f, candidate, &record);
                assert!(record
                    .effects
                    .iter()
                    .all(|e| e.attempt == 1 && e.submission_generation == 1));
                break;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "original stopped projection did not settle: {record:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    (stopped, owners)
}

pub(in super::super) fn owners_joined(owners: &[std::sync::Weak<dyn std::any::Any + Send + Sync>]) {
    assert!(
        owners.iter().all(|owner| owner.upgrade().is_none()),
        "joined original cleanup retained a replacement root/policy/continuation/entry owner"
    );
}

/// Hold the conversation's write authority, as a change to it would.
async fn lock_conversation(
    f: &Fixture,
    conversation: &str,
) -> std::sync::Arc<connect_store::AuthorityGuardSet> {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    let store = f.server.store.clone();
    let scope = AuthorityScope::conversation(conversation, AuthorityMode::Write).unwrap();
    tokio::task::spawn_blocking(move || {
        store.acquire_authority(&[scope], &AuthorityWait::new(Duration::from_secs(2)))
    })
    .await
    .unwrap()
    .unwrap()
}

/// The numbers of the frames of a two second talk that reach `receiver`.
async fn heard(peers: &mut [Peer], source: usize, receiver: usize, name: &str) -> Vec<usize> {
    super::super::super::observe_audio(peers, source, &[receiver], name, true, None, 0)
        .await
        .iter()
        .filter(|frame| frame.receiver == receiver && frame.non_silent)
        .map(|frame| frame.number)
        .collect()
}

#[derive(Debug)]
struct Losses {
    total: usize,
    longest: usize,
}

/// The frames missing at or after frame `from`, in a talk of at least 95
/// frames: all of them, and the most in a row.
fn losses(heard: &[usize], from: usize) -> Losses {
    let mut losses = Losses {
        total: 0,
        longest: 0,
    };
    let mut row = 0;
    for number in from..95 {
        row = if heard.contains(&number) { 0 } else { row + 1 };
        losses.total += usize::from(row > 0);
        losses.longest = losses.longest.max(row);
    }
    losses
}
