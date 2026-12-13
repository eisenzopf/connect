//! Actual signed native preparation, one injected pre-Core refusal, and duplex
//! preservation. This is not a full media-quality or transport-cell rehearsal.
use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[tokio::test]
async fn production_pre_core_adoption_refusal_keeps_original_duplex_and_never_replays_movement() {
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
        ActivationAudit::RefuseBeforeCore,
    )
    .await;
}

pub(in super::super) fn original_bindings(
    f: &Fixture,
) -> Vec<(String, String, u64, Option<String>)> {
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    let mut query = c.prepare("SELECT id,state,generation,observed_runtime_id FROM connections WHERE id IN ('codec-source','codec-target') ORDER BY id").unwrap();
    let values = query
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(values.len(), 2);
    values
}

pub(in super::super) async fn send_until_refusal(peer: &mut Peer, armed: &AtomicBool) {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    let mut sent = 0;
    for _ in 0..12 {
        if !armed.load(Ordering::Acquire) {
            break;
        }
        peer.sequence += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: peer.handle,
            seq: peer.sequence,
            rtp: RtpMediaPayload {
                payload: vec![0xff; 160].into(),
                payload_type: 0,
                sequence_number: peer.sequence as u16,
                timestamp: (peer.clock.elapsed().as_micros() * 8 / 1000) as u32,
                ssrc: 0x4736_8002,
            },
        })
        .unwrap();
        match peer.client.send_native_media_datagram(&packet) {
            Ok(()) => sent += 1,
            Err(error) => {
                assert!(
                    !armed.load(Ordering::Acquire),
                    "target closed before the intended refusal: {error}"
                );
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(sent > 0, "actual native readiness input was never sent");
}

pub(in super::super) async fn verify(
    f: &Fixture,
    credential: &str,
    command: &TransitionCommand,
    candidate: &str,
    controller: &mut CanonicalHttpClient,
    peers: &mut [Peer],
    armed: Arc<AtomicBool>,
    before: Vec<(String, String, u64, Option<String>)>,
) {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    let stopped = loop {
        let record = status(f, credential, &command.operation_id).await;
        if record.state == OperationState::Failed
            && f.server
                .service
                .canonical_runtime_snapshot()
                .unwrap()
                .replacement_preparations
                == 0
        {
            break record;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "pre-Core refusal did not settle: {record:?}"
        );
        assert_ne!(
            record.state,
            OperationState::Completed,
            "pre-Core refusal must not commit movement"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(
        !armed.load(Ordering::Acquire),
        "the exact injected failure was not reached"
    );
    assert!(stopped.result.is_none());
    // E-e: was 13 Store effects at attempt 1 / generation 1: the seven
    // phases (the commit failed, not compensating), six confirmed
    // compensations, none unknown. Now: each phase before the commit taken
    // once, the commit refused before submission exactly once and never
    // taken, nothing uncertain, and no cut attempt in connect-durable.
    let view = inspect(f, credential, &command.operation_id).await;
    // Validator fix 1: exact per-stage sequences. Each preparation stage was
    // begun once, succeeded once, then compensated once by its stop phase.
    for (outcome, exact) in [
        (
            "Prepared",
            &["PreparationBegun", "Prepared", "PreparationStopped"][..],
        ),
        (
            "Allocated",
            &["AllocationBegun", "Allocated", "AllocationStopped"][..],
        ),
        (
            "Started",
            &["StartBegun", "Started", "StartedCandidateStopped"][..],
        ),
    ] {
        assert_eq!(stage_sequence(&view, outcome), exact, "{outcome}: {view:?}");
    }
    // The attach, activate and readiness phases each ran once and succeeded.
    // Their three compensations have no D6 owner phase yet: OPEN, waits on
    // E-c giving media-phase undo an owner effect (assertion-map.md).
    for phase in ["attach", "activate", "readiness"] {
        assert_media_phase(&view, phase, true);
    }
    // The commit was refused before submission, once; never committed.
    let commit = stage_sequence(&view, "Committed");
    assert!(
        commit == ["CommitNotSubmitted"] || commit == ["CommitPrepared", "CommitNotSubmitted"],
        "{view:?}"
    );
    assert!(
        !view.owner.as_ref().unwrap().phases.iter().any(|p| {
            let n = phase_name(p);
            n.contains("Uncertain") || n.ends_with("Aborted") || p.contains("ok: false")
        }),
        "{view:?}"
    );
    assert!(view.durable_effects.is_empty(), "no cut attempt: {view:?}");
    assert_eq!(view.durable_state.as_deref(), Some("failed"), "{view:?}");
    super::unpublished(f, candidate, &stopped.record_id);
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    // E-e: the commit observation {"submission":"not-started"} is the
    // absence of any cut begin in connect-durable.
    assert!(view.durable_effects.is_empty(), "{view:?}");
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM connections WHERE id=?1",
            [candidate],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    drop(c);
    wait_slots(f, 2).await;
    assert_eq!(original_bindings(f), before);
    peers[2].live = false;
    probe(
        peers,
        0,
        &[1],
        "pre-Core-refusal-retains-original-remote-to-source",
    )
    .await;
    probe(
        peers,
        1,
        &[0],
        "pre-Core-refusal-retains-original-source-to-remote",
    )
    .await;
    controller.transition(command.clone()).await.unwrap();
    let repeated = status(f, credential, &command.operation_id).await;
    assert_eq!(repeated.record_id, stopped.record_id);
    assert_eq!(repeated.state, stopped.state);
    assert_eq!(repeated.revision, stopped.revision);
    assert_eq!(
        effects_of(&inspect(f, credential, &command.operation_id).await),
        effects_of(&view)
    );
    assert_eq!(repeated.result, stopped.result);
    assert_eq!(original_bindings(f), before);
    super::unpublished(f, candidate, &repeated.record_id);
    wait_slots(f, 2).await;
    eprintln!("pre-Core native refusal: exact injection consumed, no movement/Ready, one failed commit attempt, exact candidate retired, original duplex positive in both directions, unchanged original replay");
}
