//! End-to-end G.711 observations for the isolated, single-Session handoff.
use super::*;
use crate::canonical_native_connections::cleanup::pcmu_marker::decode_ulaw;
use futures_util::FutureExt;
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use std::future::Future;
use std::panic::{resume_unwind, AssertUnwindSafe};
use std::time::Instant;

#[path = "../../../native_pcmu_sequence.rs"]
mod sequence;
use sequence::{calibrate, ordinal, payload, LIMIT, SAMPLES};

const NAMES: [&str; 3] = ["retained", "outgoing", "incoming"];

#[test]
fn pilot_markers_separate_silence_individual_and_mixed_original_sequences() {
    calibrate();
}

struct Received {
    source: usize,
    receiver: usize,
    ordinal: usize,
    at: Instant,
}

fn audiences(source: usize, receiver: usize) -> (bool, bool) {
    let private = matches!((source, receiver), (PA, CA) | (CA, PA));
    let public = matches!(
        (source, receiver),
        (RA, CA) | (CA, RA) | (RA, PA) | (CA, PA)
    );
    (private, public)
}

// A receive before the first Core entry certainly predates publication. A send
// after confirmed publication certainly postdates it. The interval inside the
// adapter call and the arrival time of buffered old media admit no stronger claim.
fn permitted_observation(
    route: (bool, bool),
    sent: Instant,
    received: Instant,
    first_enter: Option<Instant>,
    published: Option<Instant>,
) -> bool {
    let (private, public) = route;
    (private || public)
        && (private || !first_enter.is_some_and(|enter| received < enter))
        && (public || !published.is_some_and(|cut| sent > cut))
}

#[test]
fn pilot_audience_requires_closed_consultation_until_first_physical_entry() {
    let start = Instant::now();
    let enter = start + Duration::from_millis(10);
    let cut = start + Duration::from_millis(12);
    let after = cut + Duration::from_millis(1);
    let permitted = |source, receiver, sent, received| {
        permitted_observation(
            audiences(source, receiver),
            sent,
            received,
            Some(enter),
            Some(cut),
        )
    };
    for (source, receiver) in [(RA, CA), (CA, RA), (RA, PA)] {
        assert!(!permitted(
            source,
            receiver,
            start,
            enter - Duration::from_micros(1)
        ));
        assert!(permitted(source, receiver, start, enter));
        assert!(permitted(source, receiver, after, after));
    }
    assert!(permitted(CA, PA, start, start));
    assert!(permitted(PA, CA, start, after));
    assert!(!permitted(PA, CA, after, after));
    assert!(!permitted(PA, RA, start, after));
}

struct Capture {
    start: Instant,
    sent: Vec<[Instant; 3]>,
    received: Vec<Received>,
    datagrams: [u32; 3],
    unmarked: [u32; 3],
}

impl Capture {
    fn send(&mut self, peers: &mut [Peer]) {
        let index = self.sent.len();
        assert!(index < LIMIT, "pilot exceeded its 43 s marker horizon");
        let mut submitted = [Instant::now(); 3];
        for (source, peer) in peers.iter_mut().enumerate() {
            peer.sequence += 1;
            let packet = pack_rtp_datagram(&RtpDatagram {
                flags: 0,
                stream_local_id: peer.handle,
                seq: peer.sequence,
                rtp: RtpMediaPayload {
                    payload: payload(source, index).to_vec().into(),
                    payload_type: 0,
                    sequence_number: peer.sequence as u16,
                    timestamp: (peer.clock.elapsed().as_micros() * 8 / 1000) as u32,
                    ssrc: 0x4736_8000 + source as u32,
                },
            })
            .unwrap();
            submitted[source] = Instant::now();
            peer.client.send_native_media_datagram(&packet).unwrap();
        }
        self.sent.push(submitted);
    }

    fn receive(&mut self, receiver: usize, expected_handle: u16, bytes: &[u8], at: Instant) {
        let packet = unpack_rtp_datagram(bytes).unwrap();
        assert_eq!(packet.stream_local_id, expected_handle);
        assert_eq!(packet.rtp.payload_type, 0);
        self.datagrams[receiver] += 1;
        let data: &[u8; SAMPLES] = packet
            .rtp
            .payload
            .as_ref()
            .try_into()
            .expect("20 ms of PCMU");
        let pcm = data.map(|b| decode_ulaw(b) as f32);
        let count = self.received.len();
        for source in 0..3 {
            if let Some(index) = ordinal(&pcm, source) {
                assert!(
                    index < self.sent.len(),
                    "decoded a marker that was never submitted"
                );
                assert!(
                    self.received.len() < LIMIT * 3 * 4,
                    "pilot observation limit"
                );
                self.received.push(Received {
                    source,
                    receiver,
                    ordinal: index,
                    at,
                });
            }
        }
        if count == self.received.len() {
            self.unmarked[receiver] += 1;
        }
    }

    fn report(&self, pilot: &PilotRun) {
        let submit = pilot.mark_instant("sdk_submit");
        let entered = pilot.mark_instant("physical_enter");
        let published = pilot.mark_instant("physical_published");
        let us = |at: Instant| at.duration_since(self.start).as_micros() as u64;
        let mut legs = Vec::new();
        let mut audience_violations = 0;
        let boundaries_observed = matches!((submit, entered, published),
            (Some(start), Some(enter), Some(cut)) if start <= enter && enter <= cut);
        let mut evidence_complete = boundaries_observed;
        let mut public_only_before_first_enter = 0;
        for (source, source_name) in NAMES.iter().enumerate() {
            for (receiver, receiver_name) in NAMES.iter().enumerate() {
                let mut seen = std::collections::BTreeSet::new();
                let mut duplicate = 0;
                let route = audiences(source, receiver);
                let mut first_receive = None;
                let mut last_receive = None;
                let mut before_first_enter = 0;
                let mut public_only_pre_enter = 0;
                let mut gaps = Vec::new();
                let mut previous: Option<Instant> = None;
                let mut before_cut = None;
                let mut after_cut = None;
                let mut pre_submit = 0;
                let mut post_cut_submissions = 0;
                let mut delayed_at_receiver = 0;
                let mut pre_submit_delayed_at_receiver = 0;
                for mark in self
                    .received
                    .iter()
                    .filter(|m| m.source == source && m.receiver == receiver)
                {
                    first_receive.get_or_insert(mark.at);
                    last_receive = Some(mark.at);
                    let sent = self.sent[mark.ordinal][source];
                    if entered.is_some_and(|enter| mark.at < enter) {
                        before_first_enter += 1;
                        if !route.0 && route.1 {
                            public_only_pre_enter += 1;
                        }
                    }
                    if !permitted_observation(route, sent, mark.at, entered, published) {
                        audience_violations += 1;
                    }
                    if !seen.insert(mark.ordinal) {
                        duplicate += 1;
                        continue;
                    }
                    let before_submit = submit.is_some_and(|s| mark.at < s);
                    let sent_after_cut =
                        published.is_some_and(|s| self.sent[mark.ordinal][source] > s);
                    // Arrival after publication is insufficient to prove a
                    // fresh post-cut send. Delayed pre-cut submissions are
                    // observable here, but their server ingress time is unknown.
                    if published.is_some_and(|cut| mark.at >= cut) && !sent_after_cut {
                        delayed_at_receiver += 1;
                        if submit.is_some_and(|at| self.sent[mark.ordinal][source] < at) {
                            pre_submit_delayed_at_receiver += 1;
                        }
                    }
                    pre_submit += usize::from(before_submit);
                    post_cut_submissions += usize::from(sent_after_cut);
                    if let Some(prev) = previous {
                        gaps.push(mark.at.duration_since(prev).as_micros() as u64);
                    }
                    previous = Some(mark.at);
                    if published.is_some_and(|cut| mark.at < cut) {
                        before_cut = Some(mark.at);
                    } else if published.is_some() {
                        after_cut.get_or_insert(mark.at);
                    }
                }
                if matches!((source, receiver), (PA, CA) | (CA, PA)) {
                    evidence_complete &= pre_submit > 0;
                }
                if matches!(
                    (source, receiver),
                    (RA, CA) | (CA, RA) | (RA, PA) | (CA, PA)
                ) {
                    evidence_complete &= post_cut_submissions > 0;
                }
                if (source, receiver) == (CA, PA)
                    && pre_submit > 0
                    && post_cut_submissions > 0
                    && before_cut.is_some()
                    && after_cut.is_some()
                    && std::env::var_os("CONNECT_NATIVE_SESSION_UPDATE_MODE").is_some()
                {
                    connect_store::native_handoff_pilot_for_test::mark(
                        "slow_observer_audio_decoded_across_publication",
                    );
                }
                public_only_before_first_enter += public_only_pre_enter;
                legs.push(json!({
                    "source": source_name, "receiver": receiver_name,
                    "distinct_decoded":seen.len(), "duplicate_markers":duplicate,
                    "first_receive_us":first_receive.map(us), "last_receive_us":last_receive.map(us),
                    "all_observations_before_first_enter":before_first_enter,
                    "public_only_observations_before_first_enter":public_only_pre_enter,
                    "received_before_sdk_submit":pre_submit,
                    "submitted_after_physical_publication_and_decoded":post_cut_submissions,
                    "submitted_at_or_before_cut_received_after_cut":delayed_at_receiver,
                    "submitted_before_sdk_command_received_after_cut":pre_submit_delayed_at_receiver,
                    "last_receive_before_publication_us":before_cut.map(us),
                    "first_receive_after_publication_us":after_cut.map(us),
                    "gap_across_publication_us":before_cut.zip(after_cut).map(|(a,b)| us(b)-us(a)),
                    "maximum_distinct_interarrival_us":gaps.iter().max(),
                }));
            }
        }
        eprintln!(
            "native-handoff-pilot-media {}",
            json!({
                "clock":"local monotonic receiver observation", "interval_ms":20,
                "submitted_quanta_per_source":self.sent.len(),"received_datagrams":self.datagrams,
                "unmarked_datagrams":self.unmarked, "sdk_submit_us":submit.map(us),
                "first_physical_enter_us":entered.map(us), "physical_publication_us":published.map(us),
                "public_only_observations_before_first_enter":public_only_before_first_enter, "legs":legs,
                "audience_violations":audience_violations, "required_legs_observed":evidence_complete,
            })
        );
        // Finish independent receipt, role and cleanup checks for this same
        // physical handoff even when the media observations are incomplete.
        if audience_violations == 0 && boundaries_observed {
            connect_store::native_handoff_pilot_for_test::mark("observed_audiences_valid");
        }
        if evidence_complete {
            connect_store::native_handoff_pilot_for_test::mark("required_media_observed");
        }
    }
}

pub(super) async fn observe<F: Future>(pilot: &PilotRun, peers: &mut [Peer], work: F) -> F::Output {
    assert_eq!(peers.len(), 3);
    calibrate();
    let mut capture = Capture {
        start: Instant::now(),
        sent: Vec::new(),
        received: Vec::new(),
        datagrams: [0; 3],
        unmarked: [0; 3],
    };
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let control = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let result = AssertUnwindSafe(work).catch_unwind().await;
        tokio::time::sleep(Duration::from_millis(650)).await;
        result
    };
    tokio::pin!(control);
    let mut result = None;
    let mut drain_until = tokio::time::Instant::now();
    loop {
        enum Event<T> {
            Done(T),
            Tick,
            Packet(usize, Vec<u8>, Instant),
            End,
        }
        let event = {
            let receivers = peers
                .iter_mut()
                .enumerate()
                .map(|(i, peer)| {
                    Box::pin(async move {
                        let packet = peer.client.receive_native_media_datagram().await.unwrap();
                        (i, packet, Instant::now())
                    })
                })
                .collect::<Vec<_>>();
            tokio::select! {
                value = &mut control, if result.is_none() => Event::Done(value),
                _ = tick.tick(), if result.is_none() => Event::Tick,
                _ = tokio::time::sleep_until(drain_until), if result.is_some() => Event::End,
                ((i, packet, at), _, _) = select_all(receivers) => Event::Packet(i, packet, at),
            }
        };
        match event {
            Event::Done(value) => {
                result = Some(value);
                drain_until = tokio::time::Instant::now() + Duration::from_millis(500);
            }
            Event::Tick => capture.send(peers),
            Event::Packet(i, bytes, at) => capture.receive(i, peers[i].handle, &bytes, at),
            Event::End => break,
        }
    }
    let result = result.expect("control joined");
    capture.report(pilot);
    match result {
        Ok(value) => value,
        Err(panic) => resume_unwind(panic),
    }
}
