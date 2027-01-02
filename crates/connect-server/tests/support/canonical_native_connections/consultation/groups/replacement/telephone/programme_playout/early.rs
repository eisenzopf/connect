//! The admitted Native speakers stay on their original routes during private SIP preparation.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn original_duplex_survives_signed_submission_private_attachment_and_muted_activation() {
    ringing_case(Stop::EarlyPrivateProgramme).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Phase {
    attached: bool,
    activated: bool,
    readiness: bool,
}

/// Attached: the phone's answer is confirmed. Activated: the private, muted
/// audio reaches the phone. Readiness: the switch is a saved step.
async fn read_control_timeline(
    f: &Fixture,
    peer: &PeerSip,
    payload: u8,
    operation: &str,
) -> Vec<(Instant, Phase)> {
    let deadline = Instant::now() + Duration::from_secs(12);
    let silence = if payload == 0 { 0xff } else { 0xd5 };
    let mut states = Vec::new();
    let mut activated: Option<Instant> = None;
    let mut packet = [0; 4096];
    loop {
        let read = Duration::from_millis(10);
        if let Ok(Ok((n, _))) = tokio::time::timeout(read, peer.media.recv_from(&mut packet)).await
        {
            if let Some(audio) = sip_rtp_payload(&packet[..n], payload) {
                assert!(
                    audio.iter().all(|b| *b == silence),
                    "private preparation was not encoded silence"
                );
                activated.get_or_insert(Instant::now());
            }
        }
        // Off this task: the speakers of the same test share it.
        let (database, name) = (f.config.database.clone(), operation.to_owned());
        let steps = tokio::task::spawn_blocking(move || {
            let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
            let saved = rusqlite::Connection::open_with_flags(database, flags).unwrap();
            movement(&saved, &name)
        })
        .await
        .unwrap();
        let phase = Phase {
            attached: peer.methods.lock().unwrap().contains(&Method::Ack),
            activated: activated.is_some(),
            readiness: steps.iter().any(|step| step.get("Issue").is_some()),
        };
        let now = Instant::now();
        if states.last().is_none_or(|(_, last)| *last != phase) {
            states.push((now, phase));
        }
        assert!(
            !phase.readiness,
            "private activation consumed an unconfirmed programme"
        );
        if let Some(first) = activated {
            assert!(phase.attached);
            if now.duration_since(first) >= Duration::from_millis(400) {
                return states;
            }
        }
        assert!(now < deadline, "private SIP activation missing: {states:?}");
    }
}

pub(in super::super) async fn through_private_activation(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    peers: &mut [Peer],
    phone: &PeerSip,
    payload: u8,
) {
    let anchor = Instant::now();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let control = async {
        tokio::time::timeout(Duration::from_secs(5), ready_rx)
            .await
            .unwrap()
            .unwrap();
        let before_submit = Instant::now();
        controller.transition(command.clone()).await.unwrap();
        let timeline = read_control_timeline(f, phone, payload, &command.operation_id).await;
        done_tx
            .send((before_submit, timeline, Instant::now()))
            .unwrap();
    };
    let measure = async {
        let mut ready_tx = Some(ready_tx);
        let mut left = Heard::default();
        let mut right = Heard::default();
        let mut submitted_markers = Vec::new();
        let (retained, other) = peers.split_at_mut(1);
        let retained = &mut retained[0];
        let incumbent = &mut other[0];
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (submitted, timeline, end) = loop {
            tokio::select! { biased;
                done=&mut done_rx=>break done.unwrap(),
                _=tick.tick()=>{
                    emit(retained,RETAINED,0x47368000);
                    emit(incumbent,ORIGINAL,0x47368001);
                    submitted_markers.push(Instant::now());
                }
                received=retained.client.receive_native_media_datagram()=>{
                    let bytes=received.unwrap();
                    let frame=unpack_rtp_datagram(&bytes).unwrap();
                    assert_eq!(frame.stream_local_id,retained.handle);
                    if pcmu_marker::payload_has_tone(&frame.rtp.payload,ORIGINAL) {
                        left.record(Instant::now(),frame.rtp.ssrc,frame.rtp.sequence_number,frame.rtp.timestamp);
                    }
                }
                received=incumbent.client.receive_native_media_datagram()=>{
                    let bytes=received.unwrap();
                    let frame=unpack_rtp_datagram(&bytes).unwrap();
                    assert_eq!(frame.stream_local_id,incumbent.handle);
                    if pcmu_marker::payload_has_tone(&frame.rtp.payload,RETAINED) {
                        right.record(Instant::now(),frame.rtp.ssrc,frame.rtp.sequence_number,frame.rtp.timestamp);
                    }
                }
            }
            if left.times.len() >= 12 && right.times.len() >= 12 {
                if let Some(ready) = ready_tx.take() {
                    ready.send(()).unwrap();
                }
            }
        };
        let millis = |time: Instant| time.saturating_duration_since(anchor).as_millis();
        eprintln!(
            "SIP early control submitted_ms={} observed={:?}",
            millis(submitted),
            timeline
                .iter()
                .map(|(t, s)| (millis(*t), s))
                .collect::<Vec<_>>()
        );
        let activated = timeline
            .iter()
            .find_map(|(at, phase)| phase.activated.then_some(*at))
            .unwrap();
        let largest_submit = submitted_markers
            .windows(2)
            .max_by_key(|t| t[1] - t[0])
            .unwrap();
        eprintln!(
            "SIP early sources total_each={} largest_submission_gap_ms={} between_ms={}-{}",
            submitted_markers.len(),
            (largest_submit[1] - largest_submit[0]).as_millis(),
            millis(largest_submit[0]),
            millis(largest_submit[1])
        );
        let mut worst = Duration::ZERO;
        for (direction, heard) in [
            ("incumbent-to-retained", left),
            ("retained-to-incumbent", right),
        ] {
            let largest = heard.times.windows(2).max_by_key(|t| t[1] - t[0]).unwrap();
            let gap = largest[1] - largest[0];
            let tail = end.saturating_duration_since(heard.last());
            let submitted_during_gap = submitted_markers
                .iter()
                .filter(|t| **t > largest[0] && **t < largest[1])
                .count();
            let before = heard.times.iter().filter(|t| **t <= submitted).count();
            let after = heard.times.iter().filter(|t| **t >= activated).count();
            eprintln!("SIP early incumbent {direction} total={} before_submission={} after_activation={} largest_gap_ms={} between_ms={}-{} source_submissions_in_gap={} tail_ms={}",heard.times.len(),before,after,gap.as_millis(),millis(largest[0]),millis(largest[1]),submitted_during_gap,tail.as_millis());
            assert!(
                before >= 12 && after >= 12,
                "insufficient original markers around both boundaries"
            );
            worst = worst.max(gap).max(tail);
        }
        assert!(
            worst <= Duration::from_millis(220),
            "original duplex interrupted across private preparation: {worst:?}"
        );
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(control, measure);
    })
    .await
    .unwrap();
}
