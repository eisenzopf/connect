//! Previously decoded duplex on the same private candidate can go stale before H2 reserves.
use super::successive_reserved_stale::{Barrier, AWAITING_RETIREMENT, PHYSICAL_CLOSED};
use super::*;
use connect_protocol::transitions::EffectState;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_second_handoff_refuses_previously_ready_disconnected_candidate() {
    verify("before-owned-handoff-reservation", false).await;
}

pub(super) async fn verify(phase: &'static str, delay_retirement: bool) {
    let reserved = match phase {
        "before-owned-handoff-reservation" => false,
        "owned-handoff-reserved" => true,
        _ => panic!("unrecognized stale-readiness boundary"),
    };
    let counts = planner::observe();
    let f = Fixture::with_native_handoff_profile(true).await;
    let mut h = successive::prepare(&f).await;
    let audio = &mut h.fixture.programme;
    let physical = h.successor.runtime_connection_ids();
    let candidate = physical[1];
    assert!(counts
        .counts(&h.second_original)
        .duplex_candidates
        .is_empty());

    // The designated cold worker pauses outside SQL and outside the physical
    // cut, on the exact original. Other signaling and media continue normally.
    let barrier = Barrier::arm(&h.second_original, phase);
    audio.set_outgoing_silent(false);
    let duplex = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "real B/D duplex while H2 reservation is held",
        &duplex,
        &[(1, 2), (2, 1)],
    );
    audio
        .during(tokio::time::timeout(Duration::from_secs(4), async {
            while !counts
                .counts(&h.second_original)
                .duplex_candidates
                .contains(candidate)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }))
        .await
        .expect("Core matched both sides of this original's actual physical candidate");
    audio.during(barrier.wait()).await;
    let before = handoff::original(&f, &h.credential, h.next.scene.handoff);
    let expected_state = if reserved {
        OperationState::Preparing
    } else {
        OperationState::Accepted
    };
    assert_eq!(before.state, expected_state);
    assert_eq!(before.effects.len(), usize::from(reserved));
    if let [effect] = before.effects.as_slice() {
        assert_eq!(effect.state, EffectState::Prepared);
        assert_eq!((effect.attempt, effect.submission_generation), (0, 0));
    }
    assert!(!h.successor.published());

    // Both endpoints decoded this generation. The server now observes the
    // same physical candidate end before resuming the administrative worker.
    let close = delay_retirement.then(|| Barrier::arm(candidate, PHYSICAL_CLOSED));
    let decision = delay_retirement.then(|| Barrier::arm(&h.second_original, AWAITING_RETIREMENT));
    let closed_candidate = audio.close_successor();
    audio
        .during(tokio::time::timeout(Duration::from_secs(4), async {
            while !planner::observed_physical_close(candidate) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }))
        .await
        .expect("server observed the candidate's actual QUIC connection close");
    let journal = rusqlite::Connection::open_with_flags(
        f.server.store.path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let status_client = audio
        .during(Client::connect(
            h.next.config.clone(),
            "tnt_default".parse().unwrap(),
        ))
        .await
        .unwrap();
    let operation = status_client
        .restore(
            h.second_ref.clone(),
            status_client.operation_kinds().session_handoff,
        )
        .unwrap();
    let candidate_lifetime = || -> (bool, String, i64, i64) {
        journal
            .query_row(
                "SELECT l.retired,c.state,l.generation,c.generation
             FROM native_connection_lifetimes l JOIN connections c ON c.id=l.connection_id
             WHERE l.operation_record_id=?1 AND l.connection_id=?2 AND l.runtime_epoch=?3",
                rusqlite::params![
                    h.next.offer,
                    h.next.scene.connections[2],
                    f.server.store.runtime_epoch()
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .expect("the candidate's exact physical offer and epoch")
    };
    let wait_retired = || async {
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                let (retired, state, offered, current) = candidate_lifetime();
                if retired && state == "retired" && current > offered {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the exact candidate offer must publish durable retirement");
    };
    let mut delayed_window = None;
    if let (Some(close), Some(decision)) = (close, decision) {
        // The dead QUIC endpoint's custodian is paused after observing EOF and
        // before its own retirement transaction. H2 has no held writer here.
        audio.during(close.wait()).await;
        barrier.release();
        audio.during(decision.wait()).await;
        let (retired, state, offered, current) = candidate_lifetime();
        assert!(!retired && state != "retired" && offered == current);
        let still_pending = audio.during(operation.status(options())).await.unwrap();
        assert_eq!(
            still_pending.record_id.as_ref().unwrap().as_str(),
            h.second_original
        );
        assert_eq!(still_pending.state, OperationState::Preparing);
        let saved = handoff::original(&f, &h.credential, h.next.scene.handoff);
        assert_eq!(saved.effects, before.effects);
        assert!(!h.successor.published());
        // Let the unstarted-settlement loop run while the journal deliberately
        // lags. Neither surviving speaker can hear the other during the hold.
        decision.release();
        let held = audio.range(Duration::from_millis(250)).await;
        audio.require_routes("private hold during delayed durable retirement", &held, &[]);
        delayed_window = Some(json!({"candidate_generation":offered,"durable_state":state,
            "handoff_state":still_pending.state,"original_revision":still_pending.revision,
            "routes":audio.receipt("awaiting_candidate_retirement",&held)}));
        close.release();
        audio.during(wait_retired()).await;
    } else {
        audio.during(wait_retired()).await;
        barrier.release();
    }
    // Both administrative gates have now been released. QUIC's graceful
    // drain must succeed, but it is independent of the observed physical EOF.
    audio.during(closed_candidate.shutdown()).await;
    let status = audio
        .during(tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = operation.status(options()).await.unwrap();
                assert_eq!(
                    snapshot.record_id.as_ref().unwrap().as_str(),
                    h.second_original
                );
                if snapshot.state.terminal() {
                    return snapshot;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }))
        .await
        .expect("the stale physical original must reach an attributable terminal state");
    assert_eq!(status.state, OperationState::Failed);
    assert_eq!(
        status.problem.as_ref(),
        Some(&json!({"code":"forbidden","source":"native-handoff"})),
        "a generic timeout cannot satisfy the stale-candidate counter"
    );
    assert!(!h.successor.published());
    let settled = handoff::original(&f, &h.credential, h.next.scene.handoff);
    assert_eq!(settled.record_id, h.second_original);
    assert_eq!(settled.state, OperationState::Failed);
    assert_eq!(settled.effects.len(), usize::from(reserved));
    if let [effect] = settled.effects.as_slice() {
        assert_eq!(effect.id, before.effects[0].id);
        assert_eq!(effect.state, EffectState::Cancelled);
        assert_eq!((effect.attempt, effect.submission_generation), (0, 0));
    }
    let replay = audio.during(h.next.submit(h.input.clone())).await;
    assert_eq!(replay, h.second_ref);
    let recovered = audio.during(operation.status(options())).await.unwrap();
    assert_eq!(recovered.state, status.state);
    assert_eq!(recovered.record_id, status.record_id);
    assert_eq!(recovered.revision, status.revision);
    assert_eq!(
        audio.during(h.first.recover(h.first_ref.clone())).await,
        h.first_original
    );
    let prior = handoff::original(&f, &h.fixture.credential, h.first.scene.handoff);
    assert_eq!(prior.state, OperationState::Completed);
    assert_eq!(prior.effects.len(), 1);
    assert_eq!(prior.effects[0].attempt, 1);

    // R was explicitly put on hold by C2; losing D grants no B/R public
    // audience. B and R continue submitting distinct PCMU markers.
    let held = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "candidate loss leaves the retained caller on private hold",
        &held,
        &[],
    );
    let sent = audio.sent_by_source(&held);
    assert!(
        sent[0] > 10 && sent[1] > 10 && sent[2] == 0,
        "expected two live senders, got {sent:?}"
    );
    assert!(!planner::observed_physical_close(physical[0]));
    assert!(!planner::observed_physical_close(physical[2]));
    println!(
        "successive-stale-readiness-receipt {}",
        json!({
            "session":SID,"first_original":h.first_original,"second_original":h.second_original,
            "ready_then_closed_physical":candidate,"earlier_duplex":audio.receipt("candidate_ready",&duplex),
            "after_failed_original":audio.receipt("continued_private_hold",&held),"state":status.state,
            "phase":phase,"delayed_retirement":delayed_window,"problem":status.problem,"second_effects":settled.effects.len(),
        "physical_attempts":settled.effects.iter().map(|e| e.attempt).sum::<u64>(),
        "reservation_history":settled.effects.iter().map(|e| json!({"id": e.id, "state":e.state,"attempt":e.attempt,"submission_generation":e.submission_generation})).collect::<Vec<_>>(),"first_effects":prior.effects.len(),
            "first_attempt":prior.effects[0].attempt,"second_replay_revision":recovered.revision,
        "submitted_after_failure":sent
        })
    );
    status_client.close(options()).await.unwrap();
    h.shutdown().await;
    f.server.shutdown().await.unwrap();
}
