//! Decode source- and phase-specific PCMU on each freshly negotiated SDK Stream.
use super::*;
use std::{collections::BTreeSet, ops::Range};

#[path = "media/observer.rs"]
mod observer;
pub(super) use observer::committed_observer_phase;

const CADENCE: Duration = Duration::from_millis(20);
// Disjoint from the pre-crash Programme and the old-socket probes (1900..1948).
const FIRST: usize = 2000;
// Send/receive starts with B published to R only. Never credit those frames to
// the later D subscription, even if a buffered packet arrives at the boundary.
const PARTIAL: Range<usize> = 1950..FIRST;
const BAND: usize = 60;

fn packet(source: usize, serial: u32, timestamp: u32, ordinal: usize) -> sdk::RtpPacket {
    let mut rtp = vec![0x80, 0];
    rtp.extend_from_slice(&(serial as u16).to_be_bytes());
    rtp.extend_from_slice(&timestamp.to_be_bytes());
    rtp.extend_from_slice(&(0x4350_5500 + source as u32).to_be_bytes());
    rtp.extend_from_slice(&sequence::payload(source, ordinal));
    sdk::RtpPacket::new(serial, rtp).unwrap()
}

fn source_markers(packet: &sdk::RtpPacket) -> [Option<usize>; 3] {
    assert_eq!(packet.header().payload_type, 0);
    let pcmu: [u8; sequence::SAMPLES] = packet.payload().try_into().expect("20 ms mono PCMU");
    let samples = pcmu.map(|s| decode_ulaw(s) as f32);
    std::array::from_fn(|source| sequence::ordinal(&samples, source))
}

struct Programme<'a> {
    peers: [&'a sdk::Stream; 3],
    speakers: &'static [usize],
    clock: Instant,
    serial: u32,
    cadence: tokio::time::Interval,
}

impl Programme<'_> {
    async fn during<T>(
        &mut self,
        markers: Range<usize>,
        action: impl Future<Output = T>,
    ) -> (T, Value) {
        // Pacing and RTP sequence continue across selections and replay.
        let base = markers.start;
        let minimum_fresh = if self.speakers.contains(&1) {
            PARTIAL.start
        } else {
            FIRST
        };
        let subscribed = |source: usize, receiver: usize| {
            source != receiver
                && self.speakers.contains(&source)
                && !(markers == PARTIAL && source == 1 && receiver == 2)
        };
        let mut sent = 0usize;
        let mut received: [[BTreeSet<usize>; 3]; 3] = Default::default();
        tokio::pin!(action);
        let outcome = loop {
            let (receiver, frame) = tokio::select! {
                result=&mut action=>break result,
                _=self.cadence.tick()=>{
                    let ts=(self.clock.elapsed().as_micros()*8/1000) as u32;
                    let mark=base+sent%markers.len();
                    for &lane in self.speakers {
                        self.peers[lane].send_rtp(packet(lane,self.serial,ts,mark),options()).await.unwrap();
                    }
                    self.serial+=1;
                    sent+=1;
                    continue;
                }
                v=self.peers[0].receive_packet(options())=>(0,v),
                v=self.peers[1].receive_packet(options())=>(1,v),
                v=self.peers[2].receive_packet(options())=>(2,v),
            };
            let sdk::MediaPacket::Rtp(p) = frame.unwrap() else {
                continue;
            };
            for (source, marker) in source_markers(&p).into_iter().enumerate() {
                if let Some(marker) = marker {
                    assert!((minimum_fresh..markers.end).contains(&marker), "fresh receiver {receiver} decoded an old or future marker from {source}: {marker}");
                    assert!(subscribed(source, receiver), "fresh receiver decoded forbidden path {source}->{receiver}: marker {marker}");
                    if markers.contains(&marker) {
                        assert!(
                            marker < base + sent,
                            "fresh receiver decoded a marker not yet sent"
                        );
                        received[source][receiver].insert(marker);
                    }
                }
            }
        };
        let distinct = received.map(|row| row.map(|markers| markers.len()));
        for &source in self.speakers {
            for receiver in 0..self.peers.len() {
                if subscribed(source, receiver) {
                    assert!(
                        distinct[source][receiver] > 10,
                        "fresh source {source} to receiver {receiver} in marker band {markers:?}: sent {sent}, decoded counts {distinct:?}"
                    );
                }
            }
        }
        (
            outcome,
            json!({"marker_base":base,"distinct_markers_per_band":markers.len(),"submitted_each_speaker":sent,
            "distinct_decoded_by_source_and_receiver":distinct,"old_or_forbidden_markers_decoded":0}),
        )
    }
}

pub(super) async fn verify(
    peers: [&sdk::Stream; 3],
    outgoing_direction: Direction,
    select_outgoing_at_d: impl Future<Output = Option<Value>>,
    action: impl Future<Output = Value>,
) -> (Value, Value, Option<Value>) {
    let (speakers, outgoing_label, refused): (&[usize], _, _) = match outgoing_direction {
        Direction::Recvonly => {
            let refused = peers[1]
                .send_rtp(packet(1, 0, 0, FIRST), options())
                .await
                .expect_err("negotiated recvonly B must not send");
            assert_eq!(refused.certainty, sdk::Certainty::NotSubmitted);
            (&[0, 2], "outgoing-receive-only", Some(refused))
        }
        Direction::Sendrecv => (&[0, 1, 2], "outgoing-send-receive", None),
        _ => panic!("unsupported outgoing reconnect direction {outgoing_direction:?}"),
    };
    let mut group = Programme {
        peers,
        speakers,
        clock: Instant::now(),
        serial: 1,
        cadence: tokio::time::interval(CADENCE),
    };
    group
        .cadence
        .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let window = Duration::from_millis(650);
    let partial = if outgoing_direction == Direction::Sendrecv {
        Some(group.during(PARTIAL, tokio::time::sleep(window)).await.1)
    } else {
        None
    };
    let selection = select_outgoing_at_d.await;
    assert_eq!(selection.is_some(), partial.is_some());
    let band = |phase| FIRST + phase * BAND..FIRST + (phase + 1) * BAND;
    let (_, before) = group.during(band(0), tokio::time::sleep(window)).await;
    let (original, during) = group
        .during(band(1), async {
            let (original, ()) = tokio::join!(action, tokio::time::sleep(window));
            original
        })
        .await;
    let (_, after) = group.during(band(2), tokio::time::sleep(window)).await;
    let mut receipt = json!({"order":["retained",outgoing_label,"incoming"],"before_replay":before,
        "during_replay_and_old_socket_probe":during,"after_replay":after});
    if let Some(refused) = refused {
        receipt["recvonly_send_attempt"] = json!({"kind":format!("{:?}",refused.kind),
            "certainty":format!("{:?}",refused.certainty)});
    }
    if let Some(partial) = partial {
        receipt["before_incoming_subscribes_to_outgoing"] = partial;
    }
    (receipt, original, selection)
}
