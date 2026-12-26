//! A key press writes to the conversation, so audio reads must let go of it
//! for a moment. Audio that runs already must not pay for that.
use super::*;
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};

/// What arrived of the frames that were sent both ways for two seconds.
#[derive(Debug, Default)]
struct Heard {
    frames: usize,
    longest_gap: Duration,
    /// Every pause a listener could notice: since the start, and how long.
    pauses: Vec<(Duration, Duration)>,
}
impl Heard {
    fn frame(&mut self, start: tokio::time::Instant, last: &mut tokio::time::Instant) {
        self.frames += 1;
        self.pause(start, *last);
        *last = tokio::time::Instant::now();
    }
    fn pause(&mut self, start: tokio::time::Instant, last: tokio::time::Instant) {
        let gap = last.elapsed();
        self.longest_gap = self.longest_gap.max(gap);
        if gap > Duration::from_millis(30) {
            self.pauses.push((last - start, gap));
        }
    }
}
const FRAMES: usize = 110;

fn marked(payload: &[u8]) -> bool {
    payload.iter().any(|b| !matches!(*b, 0xff | 0x7f))
}

/// Both people speak at once, `during` runs meanwhile.
async fn both_speak(
    peer: &PeerSip,
    native: &mut Peer,
    during: impl std::future::Future<Output = ()>,
) -> [Heard; 2] {
    let start = tokio::time::Instant::now();
    let until = start + Duration::from_millis(20 * FRAMES as u64 + 400);
    let mut to_native = Heard::default();
    let mut to_phone = Heard::default();
    let (mut last_native, mut last_phone) = (start, start);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    let mut sent = 0;
    let mut buffer = [0; 4096];
    let talk = async {
        while tokio::time::Instant::now() < until {
            tokio::select! {
                _ = tick.tick(), if sent < FRAMES => {
                    sent += 1;
                    peer.send_rtp_marker(0, 16).await;
                    native.sequence += 1;
                    let packet = pack_rtp_datagram(&RtpDatagram {
                        flags: 0,
                        stream_local_id: native.handle,
                        seq: native.sequence,
                        rtp: RtpMediaPayload {
                            payload: (0..160)
                                .map(|i| if i % 16 < 8 { 0x80 } else { 0x00 })
                                .collect::<Vec<_>>()
                                .into(),
                            payload_type: 0,
                            sequence_number: native.sequence as u16,
                            timestamp: (native.clock.elapsed().as_micros() * 8 / 1000) as u32,
                            ssrc: 0x4736_0c03,
                        },
                    })
                    .unwrap();
                    native.client.send_native_media_datagram(&packet).unwrap();
                }
                bytes = native.client.receive_native_media_datagram() => {
                    let bytes = bytes.unwrap();
                    let packet = unpack_rtp_datagram(&bytes).unwrap();
                    if packet.stream_local_id == native.handle && marked(&packet.rtp.payload) {
                        to_native.frame(start, &mut last_native);
                    }
                }
                packet = peer.media.recv_from(&mut buffer) => {
                    let (n, _) = packet.unwrap();
                    if sip_rtp_payload(&buffer[..n], 0).is_some_and(marked) {
                        to_phone.frame(start, &mut last_phone);
                    }
                }
                _ = tokio::time::sleep_until(until) => {}
            }
        }
    };
    tokio::join!(talk, during);
    // The last 400 ms are only for packets that are still on their way.
    to_native.pause(start, last_native);
    to_phone.pause(start, last_phone);
    [to_native, to_phone]
}

/// Somebody else reads the conversation for longer than a key press waits.
/// The press keeps asking for its turn all that time and then gives up.
pub(crate) async fn audio_beside_a_waiting_key_press(
    f: &Fixture,
    peer: &PeerSip,
    native: &mut Peer,
    cid: &str,
) {
    use connect_store::{AuthorityMode, AuthorityScope};
    let warm = both_speak(peer, native, async {}).await;
    eprintln!("both speak, first time: {warm:?}");
    let alone = both_speak(peer, native, async {}).await;
    let scope = |mode| AuthorityScope::conversation(cid, mode).unwrap();
    let mut read = None;
    for _ in 0..200 {
        read = f
            .server
            .store
            .try_acquire_authority(&[scope(AuthorityMode::Read)])
            .ok();
        if read.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let read = read.expect("the conversation can be read");
    let waiting = both_speak(peer, native, async {
        send_info(peer).await;
    })
    .await;
    drop(read);
    eprintln!("both speak alone: {alone:?}, beside a waiting key press: {waiting:?}");
    for (way, alone, waiting) in [
        ("to the native peer", &alone[0], &waiting[0]),
        ("to the phone", &alone[1], &waiting[1]),
    ] {
        assert!(alone.frames + 5 >= FRAMES, "{way}: {alone:?}");
        assert!(
            waiting.frames + 2 >= alone.frames,
            "{way}: {waiting:?} beside a waiting key press, {alone:?} alone"
        );
        assert!(
            waiting.longest_gap <= alone.longest_gap + Duration::from_millis(60),
            "{way}: {waiting:?} beside a waiting key press, {alone:?} alone"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_audio_runs_on_while_a_key_press_waits_for_its_turn() {
    initial_selected_signal_case(
        false,
        "EdDSA",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some("received-waiting"),
    )
    .await;
}
