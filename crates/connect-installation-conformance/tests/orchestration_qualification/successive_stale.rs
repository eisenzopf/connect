//! Previously decoded duplex on the same private candidate can go stale before H2 reserves.
use super::successive_reserved_stale::Barrier;
use super::*;
use connect_protocol::transitions::EffectState;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_second_handoff_refuses_previously_ready_disconnected_candidate() {
    verify("before-owned-handoff-reservation", false).await;
}

fn journal(path: &std::path::Path) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

/// The journal address of the newest offer that opened `connection`.
fn candidate_offer(path: &std::path::Path, connection: &str) -> i64 {
    journal(path)
        .query_row(
            "SELECT max(seq) FROM durable_journal_facts
             WHERE subject_kind=13 AND seq=original_seq
               AND json_extract(CAST(body AS TEXT),'$.change.Device.Accept.seed.connection')=?1",
            [connection],
            |row| row.get(0),
        )
        .expect("the candidate's exact physical offer")
}

/// The generation at which this exact offer's connection was retired.
fn retired_generation(path: &std::path::Path, offer: i64) -> Option<u64> {
    let bodies: Vec<Vec<u8>> = journal(path)
        .prepare(
            "SELECT body FROM durable_journal_facts
             WHERE subject_kind=13 AND original_seq=?1 AND terminal=1",
        )
        .unwrap()
        .query_map([offer], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    bodies.iter().find_map(|body| {
        let fact: Value = serde_json::from_slice(body).unwrap();
        let public = &fact["change"]["Device"]["Public"];
        let retired = public["events"]
            .as_array()?
            .iter()
            .any(|event| event[1]["kind"] == "connection_retired");
        retired.then(|| public["generation"].as_u64().unwrap())
    })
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
    // To delay its durable retirement, another process holds the database
    // writer. Signaling reads and both media pumps must continue without it.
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
    // The first read opens this client's own connection, before any count.
    let open = audio.during(operation.status(options())).await.unwrap();
    assert_eq!(open.state, expected_state);
    let candidate_offer = candidate_offer(f.server.store.path(), h.next.scene.connections[2]);
    let writer = delay_retirement.then(|| {
        let writer = rusqlite::Connection::open(f.server.store.path()).unwrap();
        writer.busy_timeout(Duration::from_secs(2)).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        writer
    });
    let physical_peers = || {
        f.server
            .service
            .canonical_runtime_snapshot()
            .expect("installed runtime")
            .physical_peers
    };
    let connected = physical_peers();
    let closed_candidate = audio.close_successor();
    audio
        .during(tokio::time::timeout(Duration::from_secs(4), async {
            while physical_peers() != connected - 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }))
        .await
        .expect("server observed the candidate's actual QUIC connection close");
    // Only the candidate has gone.
    let survivors = physical_peers();
    let retired = || retired_generation(f.server.store.path(), candidate_offer);
    let wait_retired = || async {
        tokio::time::timeout(Duration::from_secs(6), async {
            while retired().is_none_or(|generation| generation <= 1) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the exact candidate offer must publish durable retirement");
    };
    let mut delayed_window = None;
    if let Some(writer) = writer {
        // The server has seen the dead QUIC endpoint and the handoff worker
        // runs again, while the retirement can't be written yet.
        barrier.release();
        // The consultant's device is gone, so nothing reaches it and nothing
        // of it is heard. Whether caller and agent already hear each other
        // while the loss can't be saved is left open here.
        let held = audio.range(Duration::from_millis(250)).await;
        let routes = audio.routes(&held);
        for other in 0..2 {
            assert_eq!(
                (routes[2][other], routes[other][2]),
                (0, 0),
                "the lost consultant during delayed durable retirement: \
                 forbidden decoded route with {other}, observed {routes:?}"
            );
        }
        assert_eq!((routes[2][2], audio.sent_by_source(&held)[2]), (0, 0));
        let still_pending = audio.during(operation.status(options())).await.unwrap();
        assert_eq!(
            still_pending.record_id.as_ref().unwrap().as_str(),
            h.second_original
        );
        assert_eq!(still_pending.state, OperationState::Preparing);
        assert_eq!(still_pending.revision, before.revision);
        assert!(!h.successor.published());
        delayed_window = Some(json!({"handoff_state":still_pending.state,
            "original_revision":still_pending.revision,
            "routes":audio.receipt("awaiting_candidate_retirement",&held)}));
        assert_eq!(retired(), None, "the hold must outlast the observation");
        writer.execute_batch("ROLLBACK").unwrap();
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
    let prior = handoff::original(&f, &h.fixture.credential, h.first.scene.handoff);
    assert_eq!(prior.state, OperationState::Completed);
    assert_eq!(prior.effects.len(), 1);
    assert_eq!(prior.effects[0].attempt, 1);

    // C2 put R on hold to talk to D in private. D is gone, so that talk is
    // over and the server gives the call back by itself: R and B hear each
    // other again, and nobody hears D. The failed handoff grants nothing;
    // the restored audience is the one from before the consultation.
    // B and R continue submitting distinct PCMU markers.
    let restored = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "candidate loss gives the retained caller back to the agent",
        &restored,
        &[(0, 1), (1, 0)],
    );
    let sent = audio.sent_by_source(&restored);
    assert!(
        sent[0] > 10 && sent[1] > 10 && sent[2] == 0,
        "expected two live senders, got {sent:?}"
    );
    assert_eq!(
        physical_peers(),
        survivors,
        "both surviving speakers must keep their physical connections"
    );
    // These open and close clients of their own, so they follow the count.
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
    println!(
        "successive-stale-readiness-receipt {}",
        json!({
            "session":SID,"first_original":h.first_original,"second_original":h.second_original,
            "ready_then_closed_physical":candidate,"earlier_duplex":audio.receipt("candidate_ready",&duplex),
            "after_failed_original":audio.receipt("call_given_back",&restored),"state":status.state,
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
