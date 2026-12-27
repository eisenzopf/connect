//! A reserved handoff that has not switched ends at once when it loses what it
//! needs, although its new device is still connected and could carry the call.
use super::successive_reserved_stale::Barrier;
use super::*;
use connect_protocol::transitions::{EffectState, OperationRecord};

/// What a reserved handoff loses before its switch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lost {
    Caller,
    Agent,
    /// The grant that asked for the handoff. Nobody disconnects.
    Requester,
    /// The new device's grant. Its connection is fenced, not closed.
    CandidateGrant,
}

/// The rest of the 60 second lease must not decide the result.
const PROMPT: Duration = Duration::from_secs(8);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_reserved_handoff_ends_when_the_caller_disconnects() {
    verify(Lost::Caller).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_reserved_handoff_ends_when_the_current_agent_disconnects() {
    verify(Lost::Agent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_reserved_handoff_ends_when_the_requester_loses_permission() {
    verify(Lost::Requester).await;
}

/// ORCH-CONSULT/handoff-unpublished-consultant-fenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_reserved_handoff_restores_the_call_when_the_new_device_is_revoked() {
    verify(Lost::CandidateGrant).await;
}

async fn verify(lost: Lost) {
    let f = Fixture::with_native_handoff_profile(true).await;
    let mut h = successive::prepare(&f).await;
    let store = &f.server.store;
    // A second grant of the requester reads the original after a revocation.
    let requester = store
        .authenticate(&h.next.config.credential)
        .unwrap()
        .identity_id;
    let reader = store
        .issue(
            &requester,
            setup::media_grant(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap()
        .id;
    let audio = &mut h.fixture.programme;
    let barrier = Barrier::arm(&h.second_original, "owned-handoff-reserved");
    audio.set_outgoing_silent(false);
    audio.during(barrier.wait()).await;
    let before = handoff::original(&f, &reader, h.next.scene.handoff);
    assert_eq!(before.record_id, h.second_original);
    assert_eq!(before.state, OperationState::Preparing);
    assert_eq!(before.effects.len(), 1);
    assert_eq!(before.effects[0].state, EffectState::Prepared);

    let physical_peers = || {
        f.server
            .service
            .canonical_runtime_snapshot()
            .expect("installed runtime")
            .physical_peers
    };
    let connected = physical_peers();
    let revoke = |credential: &str| {
        let id = store.authenticate(credential).unwrap().credential_id;
        store.revoke(&h.fixture.admin, &id).unwrap();
    };
    let gone = match lost {
        Lost::Caller | Lost::Agent => {
            let peer = audio.take(usize::from(lost == Lost::Agent));
            peer.close();
            audio
                .during(tokio::time::timeout(Duration::from_secs(4), async {
                    while physical_peers() != connected - 1 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }))
                .await
                .expect("server observed the party's QUIC connection close");
            Some(peer)
        }
        Lost::Requester => {
            revoke(&h.next.config.credential);
            None
        }
        Lost::CandidateGrant => {
            // Asked of the server itself: does it still hold this device's
            // route? It does now, so the question names the right connection.
            let service = f.server.service.clone();
            let device = audio.connection_ids()[2]
                .expect("the new device is attached")
                .to_owned();
            let route = planner::route_of(&h.next.offer, &device);
            let live = move || service.canonical_native_connection_live(&route);
            assert_eq!(live(), Some(true));
            audio.withdraw_successor(live);
            revoke(&h.candidate.credential);
            None
        }
    };
    let revoked = audio.mark();
    let released = Instant::now();
    barrier.release();
    let settled: OperationRecord = audio
        .during(tokio::time::timeout(PROMPT, async {
            loop {
                let seen = handoff::original(&f, &reader, h.next.scene.handoff);
                if seen.state.terminal() {
                    return seen;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }))
        .await
        .unwrap_or_else(|_| panic!("{lost:?}: the reserved handoff waited for its lease"));
    let settled_after = released.elapsed();
    assert_eq!(settled.record_id, h.second_original);
    assert_eq!(settled.state, OperationState::Failed);
    assert_eq!(
        settled.problem,
        Some(json!({"code":"forbidden","source":"native-handoff"}))
    );
    assert_eq!(settled.effects.len(), 1);
    assert_eq!(settled.effects[0].id, before.effects[0].id);
    assert_eq!(settled.effects[0].state, EffectState::Cancelled);
    assert_eq!(
        (
            settled.effects[0].attempt,
            settled.effects[0].submission_generation
        ),
        (0, 0)
    );
    assert!(!h.successor.published());

    // Peers: 0 is the caller, 1 the agent and 2 the new device.
    let expected: &[(usize, usize)] = match lost {
        // The consultation stays private until someone returns or ends it.
        Lost::Caller | Lost::Requester => &[(1, 2), (2, 1)],
        // The caller stays on hold and never hears the consultant.
        Lost::Agent => &[],
        // The consultation ends with its consultant and the call is restored.
        Lost::CandidateGrant => &[(0, 1), (1, 0)],
    };
    let restored = if lost == Lost::CandidateGrant {
        audio
            .during(tokio::time::sleep(Duration::from_millis(1500)))
            .await;
        let since = revoked.2;
        assert_eq!(audio.successor_heard(since), 0, "the revoked device heard");
        let ended = audio
            .successor_ended()
            .expect("the server ended the device");
        let restored = audio.restored(since).expect("the call was not restored");
        // Ask the server at the first restored sound, not the device: when
        // the device sees its own close is not promised.
        assert!(ended.duration_since(since) < Duration::from_millis(1500));
        assert_eq!(
            audio.live_at_restore(),
            Some(Some(false)),
            "the call was restored while the server still held the revoked device"
        );
        Some((ended - since, restored - since))
    } else {
        None
    };
    // Let packets of the previous audience drain before counting.
    audio.range(Duration::from_millis(300)).await;
    let after = audio.range(Duration::from_millis(500)).await;
    audio.require_routes("after the reserved handoff ended", &after, expected);
    let again = handoff::original(&f, &reader, h.next.scene.handoff);
    assert_eq!(again.revision, settled.revision);
    println!(
        "reserved-withdrawn-receipt {}",
        json!({"lost":format!("{lost:?}"),"original":h.second_original,
            "settled_ms":settled_after.as_millis(),"problem":settled.problem,
            "device_ended_ms":restored.map(|(ended, _)| ended.as_millis()),
            "restored_ms":restored.map(|(_, restored)| restored.as_millis()),
            "routes":audio.receipt("after",&after)})
    );
    if let Some(peer) = gone {
        audio.during(peer.shutdown()).await;
    }
    h.shutdown().await;
    f.server.shutdown().await.unwrap();
}
