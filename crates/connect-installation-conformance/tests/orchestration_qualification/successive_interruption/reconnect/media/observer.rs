//! Probe a committed Observer through the signed native SDK and independently
//! decode the selected source from both other participants' mixed PCMU.
use super::*;
use std::collections::BTreeMap;

const OUTGOING: usize = 1;
const OUTGOING_TICKS: usize = 32;
// Continue receiving on all peers and sending R and D after B's last submission.
const PHASE_TICKS: usize = OUTGOING_TICKS + 13;

/// 0 = signed Participant, 1 = committed Observer on the same Connection,
/// 2 = committed Observer with a new signed offer and receiver selections.
pub(in super::super) async fn committed_observer_phase(
    streams: [&sdk::Stream; 3],
    phase: usize,
    started: Instant,
) -> Value {
    assert!(phase < 3);
    let base = FIRST + phase * PHASE_TICKS;
    assert!(base + PHASE_TICKS <= sequence::LIMIT);
    let mut received: [[BTreeSet<usize>; 3]; 3] = Default::default();
    let mut earlier: [[BTreeSet<usize>; 3]; 3] = Default::default();
    let mut outgoing_locally_queued = 0;
    let mut outgoing_submit_errors = BTreeMap::<String, usize>::new();
    let mut outgoing_receive_error = None;
    let mut outgoing_attempt_ms = [0u64; OUTGOING_TICKS];
    // For each receiver, first and last in-band B arrivals (ordinal, elapsed ms).
    let mut outgoing_arrivals = [[None; 2]; 3];
    let mut ticks = 0;
    let mut cadence = tokio::time::interval(CADENCE);
    cadence.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            let (receiver, message) = tokio::select! {
                biased;
                _ = cadence.tick() => {
                    if ticks == PHASE_TICKS {
                        break;
                    }
                    let timestamp = ((phase * PHASE_TICKS + ticks) * sequence::SAMPLES) as u32;
                    for source in [OUTGOING, 0, 2] {
                        let limit = if source == OUTGOING { OUTGOING_TICKS } else { PHASE_TICKS };
                        if ticks >= limit {
                            continue;
                        }
                        let serial = (phase * limit + ticks + 1) as u32;
                        if source == OUTGOING {
                            outgoing_attempt_ms[ticks] = started.elapsed().as_millis() as u64;
                        }
                        let result = streams[source].send_rtp(packet(source, serial, timestamp, base + ticks), options()).await;
                        if source == OUTGOING {
                            match result {
                                Ok(_) => outgoing_locally_queued += 1,
                                Err(err) => *outgoing_submit_errors
                                    .entry(format!("{:?}/{:?}", err.kind, err.certainty)).or_default() += 1,
                            }
                        } else {
                            result.expect("retained and incoming sources must remain live");
                        }
                    }
                    ticks += 1;
                    continue;
                }
                packet = streams[0].receive_packet(options()) => (0, packet),
                packet = streams[1].receive_packet(options()), if outgoing_receive_error.is_none() => (1, packet),
                packet = streams[2].receive_packet(options()) => (2, packet),
            };
            let frame = match message {
                Ok(sdk::MediaPacket::Rtp(packet)) => packet,
                Ok(_) => continue,
                Err(err) if receiver == OUTGOING => {
                    outgoing_receive_error = Some(format!("{:?}/{:?}", err.kind, err.certainty));
                    continue;
                }
                Err(err) => panic!("receive on unchanged peer {receiver}: {err:?}"),
            };
            for (source, marker) in source_markers(&frame).into_iter().enumerate() {
                let Some(marker) = marker else { continue };
                assert_ne!(source, receiver, "source looped back to itself");
                assert!((FIRST..base + ticks).contains(&marker), "unexpected or unsent phase {phase} marker {marker} on {source}->{receiver}");
                if marker >= base {
                    if source == OUTGOING {
                        assert!(marker < base + OUTGOING_TICKS);
                        let arrival = (marker, started.elapsed().as_millis() as u64);
                        outgoing_arrivals[receiver][0].get_or_insert(arrival);
                        outgoing_arrivals[receiver][1] = Some(arrival);
                    }
                    received[source][receiver].insert(marker);
                } else {
                    // A pre-ACK packet draining after the role update says
                    // nothing about whether a post-ACK packet was published.
                    earlier[source][receiver].insert(marker);
                }
            }
        }
    }).await.expect("Observer media phase exceeded its local deadline");
    let controls_after_b = [
        received[0][2].range(base + OUTGOING_TICKS..).count(),
        received[2][0].range(base + OUTGOING_TICKS..).count(),
    ];
    // The last eight B emissions measure the settled active route separately
    // from any early frames published immediately after the acknowledged change.
    let settled_b = [0, 2].map(|receiver| {
        received[OUTGOING][receiver]
            .range(base + OUTGOING_TICKS - 8..)
            .count()
    });
    // Measure all emitted control markers, including any missing at either edge.
    // Each marker represents 20 ms of source audio. Receiver playout is separate.
    let longest_missing = |source: usize, receiver: usize| {
        let mut run = 0;
        let mut longest = 0;
        for marker in base..base + PHASE_TICKS {
            if received[source][receiver].contains(&marker) {
                run = 0;
            } else {
                run += 1;
                longest = longest.max(run);
            }
        }
        longest
    };
    let control_gaps = json!({
        "retained_to_incoming":longest_missing(0, 2), "incoming_to_retained":longest_missing(2, 0),
        "retained_to_outgoing":longest_missing(0, 1), "incoming_to_outgoing":longest_missing(2, 1),
    });
    let distinct = received.map(|row| row.map(|markers| markers.len()));
    let prior = earlier.map(|row| row.map(|markers| markers.len()));
    let receipt = json!({
        "phase":phase, "source_and_receiver_order":["retained","outgoing","incoming"],
        "marker_base":base, "distinct_markers_per_band":PHASE_TICKS,
        "outgoing_submit_attempts":OUTGOING_TICKS, "outgoing_locally_queued":outgoing_locally_queued,
        "outgoing_attempt_ms_since_phase_start":outgoing_attempt_ms,
        "outgoing_first_last_arrival_by_receiver_ordinal_and_elapsed_ms":outgoing_arrivals,
        "last_eight_outgoing_markers_decoded_at_retained_and_incoming":settled_b,
        "phase_elapsed_ms":started.elapsed().as_millis() as u64,
        "longest_consecutive_missing_control_markers_including_phase_edges":control_gaps,
        "outgoing_submit_errors":outgoing_submit_errors, "outgoing_receive_error":outgoing_receive_error,
        "distinct_decoded_by_source_and_receiver":distinct, "earlier_phase_decoded_separately":prior,
        "retained_to_incoming_and_reverse_after_last_outgoing_send":controls_after_b,
        "outgoing_audible_at_retained":distinct[OUTGOING][0] > 0,
        "outgoing_audible_at_incoming":distinct[OUTGOING][2] > 0,
        "outgoing_receives_both":distinct[0][OUTGOING] > 10 && distinct[2][OUTGOING] > 10,
    });
    assert!(
        distinct[0][2] > 10
            && distinct[2][0] > 10
            && controls_after_b.iter().all(|&count| count > 3),
        "unrelated signed duplex controls including the drain window must pass: {receipt}"
    );
    if phase == 0 {
        assert!(
            outgoing_locally_queued == OUTGOING_TICKS
                && distinct[OUTGOING][0] > 10
                && distinct[OUTGOING][2] > 10
                && receipt["outgoing_receives_both"] == true,
            "source and both selected routes must work before committing Observer: {receipt}"
        );
    }
    receipt
}
