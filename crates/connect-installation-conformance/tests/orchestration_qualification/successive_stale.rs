//! Previously decoded duplex on the same private candidate can go stale before H2 reserves.
use super::*;
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_second_handoff_refuses_previously_ready_disconnected_candidate() {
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

    // The signed command is accepted. Cold planning reads this identity.
    // Reserving the original requires its writer, so the test controls the
    // precise order without synthesizing a readiness token or pausing media.
    let read = f
        .server
        .store
        .acquire_authority(
            &[AuthorityScope::identity(&h.next.config.identity_id, AuthorityMode::Read).unwrap()],
            &AuthorityWait::new(Duration::from_secs(3)),
        )
        .unwrap();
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
    assert!(!h.successor.published());

    // Both endpoints decoded this generation. The server now observes the
    // same physical candidate end before it gets the chance to reserve H2.
    audio.disconnect_successor().await;
    audio
        .during(tokio::time::timeout(Duration::from_secs(4), async {
            while !planner::observed_physical_close(candidate) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }))
        .await
        .expect("server observed the candidate's actual QUIC connection close");
    drop(read);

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
    let status = audio
        .during(tokio::time::timeout(Duration::from_secs(37), async {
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
    assert!(
        settled.effects.is_empty(),
        "pre-reservation loss cannot create an applied attempt"
    );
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
            "problem":status.problem,"second_effects":settled.effects.len(),"first_effects":prior.effects.len(),
            "first_attempt":prior.effects[0].attempt,"second_replay_revision":recovered.revision,
        "submitted_after_failure":sent
        })
    );
    status_client.close(options()).await.unwrap();
    h.shutdown().await;
    f.server.shutdown().await.unwrap();
}
