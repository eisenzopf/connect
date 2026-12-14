//! Keep both sources running while reading signed reports so a silent
//! network or a successful local enqueue cannot by itself prove mute.
use super::*;
use connect_client::canonical::NativeDatagrams;
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use tokio::time::Instant;

pub(super) enum Audio {
    Live,
    Muted,
    Held,
}

pub(super) struct Tone {
    io: NativeDatagrams,
    handle: u16,
    next: u32,
    pub(super) period: usize,
}

#[derive(Debug, Default)]
pub(super) struct Counts {
    pub(super) sent: usize,
    pub(super) audible: usize,
    pub(super) matched: usize,
}

impl Tone {
    fn send(&mut self) {
        let seq = self.next;
        let payload = (0..160)
            .map(|n| {
                if n % self.period < self.period / 2 {
                    0x80
                } else {
                    0x00
                }
            })
            .collect::<Vec<u8>>();
        let bytes = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: self.handle,
            seq,
            rtp: RtpMediaPayload {
                payload: payload.into(),
                payload_type: 0,
                sequence_number: seq as u16,
                timestamp: seq * 160,
                ssrc: 0x4736_0b00 + self.period as u32,
            },
        })
        .unwrap();
        self.io.send(&bytes).unwrap();
        self.next += 1;
    }

    pub(super) async fn measure(
        &mut self,
        other_period: usize,
        start: Instant,
        end: Instant,
    ) -> Counts {
        let mut counts = Counts::default();
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut packets = std::collections::HashSet::new();
        loop {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(end) => return counts,
                _ = tick.tick() => {
                    self.send();
                    counts.sent += usize::from(Instant::now() >= start);
                }
                bytes = self.io.receive() => {
                    let bytes = bytes.unwrap();
                    if Instant::now() < start { continue; }
                    let Ok(packet) = unpack_rtp_datagram(&bytes) else { continue; };
                    let audio = &packet.rtp;
                    if audio.payload_type != 0 { continue; }
                    assert_eq!(packet.stream_local_id, self.handle);
                    let pcmu = &audio.payload;
                    if pcmu.iter().all(|&b| matches!(b, 0xff | 0x7f)) { continue; }
                    counts.audible += 1;
                    if matches_tone(pcmu, other_period)
                        && packets.insert((audio.ssrc, audio.sequence_number, audio.timestamp))
                    {
                        counts.matched += 1;
                    }
                }
            }
        }
    }
}

// PCMU mixing may change phase and re-encode a sample. Distinguish the
// 500 Hz and 1 kHz markers by sign transitions, allowing small edge errors.
fn matches_tone(pcmu: &[u8], period: usize) -> bool {
    let crossings = pcmu
        .windows(2)
        .filter(|p| (p[0] ^ p[1]) & 0x80 != 0)
        .count();
    let signal = pcmu.iter().filter(|&&b| b != 0xff && b != 0x7f).count();
    signal >= 120 && crossings.abs_diff(2 * pcmu.len() / period) <= 4
}

pub(super) struct Probes {
    pub(super) host: Tone,
    pub(super) guest: Tone,
}

impl Probes {
    pub(super) fn new(room: &Room, call: &Call) -> Self {
        let tone = |client: &CanonicalClient, handle, period| Tone {
            io: client.claim_native_datagrams().unwrap(),
            handle,
            next: 1000,
            period,
        };
        Self {
            host: tone(&room.host, call.host_handle, 16),
            guest: tone(&room.guest, call.guest_handle, 8),
        }
    }

    pub(super) async fn check(&mut self, room: &mut Room, audio: Audio, cadence: Option<u64>) {
        // Drain in-flight packets and require a full measurement window after
        // each change. An inactive hold is allowed to stop the reports.
        let start = Instant::now() + Duration::from_millis(600);
        let end = start + Duration::from_millis(cadence.map_or(1500, |ms| 2 * ms + 1500));
        let (host_period, guest_period) = (self.host.period, self.guest.period);
        let (host, guest, ()) = tokio::join!(
            self.host.measure(guest_period, start, end),
            self.guest.measure(host_period, start, end),
            async {
                if let Some(ms) = cadence {
                    quality_sample(room, ms, end, matches!(audio, Audio::Muted)).await;
                }
            },
        );
        eprintln!("PCMU at host {host:?}, at guest {guest:?}");
        assert!(host.sent > 20 && guest.sent > 20);
        match audio {
            Audio::Live => assert!(host.matched > 20 && guest.matched > 20),
            Audio::Muted => {
                assert_eq!(host.audible, 0, "mute leaked audio");
                assert!(guest.matched > 20, "mute lost the reverse marker");
            }
            Audio::Held => assert_eq!((host.audible, guest.audible), (0, 0)),
        }
    }
}

// Native quality counts locally accepted datagrams. The independent
// signed ingress probe checks that muted packets reach Core and are all
// rejected, while the reverse direction still carries the other marker.
fn assert_traffic(stream: &Value, muted: bool) {
    for key in ["packets_sent", "bitrate_bps"] {
        assert!(
            stream[key].as_u64().unwrap() > 0,
            "no {key} in full quality interval"
        );
    }
    let received = stream["packets_received"].as_u64().unwrap();
    if muted {
        assert_eq!(received, 0, "muted source counted as accepted ingress");
    } else {
        assert!(received > 0, "no packets_received in full quality interval");
    }
}

async fn quality_sample(room: &mut Room, interval_ms: u64, end: Instant, muted: bool) {
    let since = chrono::Utc::now();
    let mut previous: Option<(Envelope, Instant)> = None;
    loop {
        let frame = tokio::time::timeout_at(end, room.guest.receive())
            .await
            .expect("two fresh signed quality reports")
            .unwrap();
        let now = Instant::now();
        if frame.kind() != "connection.quality" || frame.timestamp() < since {
            continue;
        }
        let wire = frame.original();
        assert_eq!(wire["cid"], room.cid);
        assert_eq!(wire["sid"], SESSION);
        assert_eq!(wire["connid"], "guest-conn");
        assert!(!frame.id().trim().is_empty());
        let actual = wire["payload"]["interval_ms"].as_u64().unwrap();
        assert!(
            (interval_ms..interval_ms + 1500).contains(&actual),
            "configured {interval_ms}, received {actual}"
        );
        let [stream] = wire["payload"]["streams"].as_array().unwrap().as_slice() else {
            panic!("expected exactly the negotiated guest stream");
        };
        assert_eq!(stream["strm_id"], "guest-voice");
        if let Some((first, received)) = previous {
            // Only the second sample is entirely within this control window.
            // Compare both clocks with the reported elapsed sampling interval.
            assert_ne!(first.id(), frame.id());
            let stamped = (frame.timestamp() - first.timestamp()).to_std().unwrap();
            let delivered = now - received;
            eprintln!("quality target={interval_ms}ms measured={actual}ms signed={stamped:?} delivery={delivered:?}");
            for delta in [stamped, delivered] {
                assert!(
                    delta.abs_diff(Duration::from_millis(actual)) <= Duration::from_millis(350)
                );
            }
            assert_traffic(stream, muted);
            return;
        }
        previous = Some((frame, now));
    }
}
