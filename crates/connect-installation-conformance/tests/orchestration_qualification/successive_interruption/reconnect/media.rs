//! Decode source- and phase-specific PCMU on each freshly negotiated SDK Stream.
use super::*;
use std::collections::BTreeSet;

const CADENCE: Duration = Duration::from_millis(20);
// Disjoint from the pre-crash Programme and the old-socket probes (1900..1948).
const FIRST: usize = 2000;
const BAND: usize = 60;

fn packet(source: usize, serial: u32, timestamp: u32, ordinal: usize) -> sdk::RtpPacket {
    let mut rtp = vec![0x80, 0];
    rtp.extend_from_slice(&(serial as u16).to_be_bytes());
    rtp.extend_from_slice(&timestamp.to_be_bytes());
    rtp.extend_from_slice(&(0x4350_5500 + source as u32).to_be_bytes());
    rtp.extend_from_slice(&sequence::payload(source, ordinal));
    sdk::RtpPacket::new(serial, rtp).unwrap()
}

struct Programme<'a> {
    peers: [&'a sdk::Stream; 3],
    clock: Instant,
    serial: u32,
    cadence: tokio::time::Interval,
}

impl Programme<'_> {
    async fn during<T>(&mut self, phase: usize, action: impl Future<Output = T>) -> (T, Value) {
        // Pacing and RTP sequence continue across replay; only the marker band changes.
        let base = FIRST + phase * BAND;
        let mut sent = 0usize;
        let mut received: [[BTreeSet<usize>; 3]; 3] = Default::default();
        tokio::pin!(action);
        let outcome = loop {
            let (receiver, frame) = tokio::select! {
                result=&mut action=>break result,
                _=self.cadence.tick()=>{
                    let ts=(self.clock.elapsed().as_micros()*8/1000) as u32;
                    let mark=base+sent%BAND;
                    for lane in [0,2]{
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
            assert_eq!(p.header().payload_type, 0);
            let bytes: [u8; sequence::SAMPLES] = p.payload().try_into().expect("20 ms mono PCMU");
            let samples = bytes.map(|s| decode_ulaw(s) as f32);
            for source in 0..3 {
                if let Some(marker) = sequence::ordinal(&samples, source) {
                    assert!(marker>=FIRST,"fresh receiver {receiver} decoded a pre-crash/old-socket marker from {source}: {marker}");
                    assert!(matches!((source,receiver),(0,1)|(2,1)|(0,2)|(2,0)), "fresh receiver decoded forbidden path {source}->{receiver}: marker {marker}");
                    if (base..base + BAND).contains(&marker) {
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
        for (source, receiver) in [(0, 1), (0, 2), (2, 0), (2, 1)] {
            assert!(
                distinct[source][receiver] > 10,
                "fresh media phase {phase} sent {sent} each, counts {distinct:?}"
            );
        }
        (
            outcome,
            json!({"marker_base":base,"distinct_markers_per_band":BAND,"submitted_each_speaker":sent,
            "distinct_decoded_by_source_and_receiver":distinct,"old_or_forbidden_markers_decoded":0}),
        )
    }
}

pub(super) async fn verify(
    peers: [&sdk::Stream; 3],
    action: impl Future<Output = Value>,
) -> (Value, Value) {
    let refused = peers[1]
        .send_rtp(packet(1, 0, 0, FIRST), options())
        .await
        .expect_err("negotiated recvonly B must not send");
    assert_eq!(refused.certainty, sdk::Certainty::NotSubmitted);
    let mut group = Programme {
        peers,
        clock: Instant::now(),
        serial: 1,
        cadence: tokio::time::interval(CADENCE),
    };
    group
        .cadence
        .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let window = Duration::from_millis(650);
    let (_, before) = group.during(0, tokio::time::sleep(window)).await;
    let (original, during) = group
        .during(1, async {
            let (original, ()) = tokio::join!(action, tokio::time::sleep(window));
            original
        })
        .await;
    let (_, after) = group.during(2, tokio::time::sleep(window)).await;
    (
        json!({"order":["retained","outgoing-receive-only","incoming"],"before_replay":before,
        "during_replay_and_old_socket_probe":during,"after_replay":after,
        "recvonly_send_attempt":{"kind":format!("{:?}",refused.kind),"certainty":format!("{:?}",refused.certainty)}}),
        original,
    )
}
