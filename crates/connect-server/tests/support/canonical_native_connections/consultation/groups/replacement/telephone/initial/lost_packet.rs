//! One lost packet of a phone's sound costs the listener that one packet. What
//! the phone says afterwards still arrives in time, and all of it.
use super::*;
use tokio::time::Instant;

const TO_THE_APP: &str = "one-packet-of-the-phone-is-lost";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sound_from_a_phone_stays_in_time_after_one_lost_packet() {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some(TO_THE_APP),
    )
    .await;
}

/// The person in the app listens to the phone that the server called.
pub(super) async fn exercise(signal: Option<&str>, phone: &PeerSip, native: &mut [Peer]) -> bool {
    if signal != Some(TO_THE_APP) {
        return false;
    }
    let talk = Talk::begin();
    let app = async {
        let client = &mut native[0].client;
        while let Ok(Ok(bytes)) =
            tokio::time::timeout_at(talk.until, client.receive_native_media_datagram()).await
        {
            let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes).unwrap();
            talk.heard(&packet.rtp.payload);
        }
    };
    tokio::join!(talk.speaks(phone, 0), app);
    talk.arrived_in_time("phone to app");
    native[0].client.close();
    true
}

/// Two phones speak to each other, and each loses one packet on its way in.
#[cfg(feature = "test-support")]
pub(super) async fn between(one: (&PeerSip, u8), other: (&PeerSip, u8)) {
    let (there, back) = (Talk::begin(), Talk::begin());
    tokio::join!(
        there.speaks(one.0, one.1),
        there.hears(other.0, other.1),
        back.speaks(other.0, other.1),
        back.hears(one.0, one.1),
    );
    there.arrived_in_time("first phone to second");
    back.arrived_in_time("second phone to first");
}

/// Twelve seconds of speech. Packet `LOST` is never sent.
const PACKETS: usize = 600;
const LOST: usize = 100;
/// The number of a packet, one bit for every eight samples.
const BITS: usize = 12;

struct Talk {
    until: Instant,
    sent: Mutex<Vec<Option<Instant>>>,
    /// The first arrival of each packet.
    arrived: Mutex<Vec<Option<Instant>>>,
}

impl Talk {
    fn begin() -> Self {
        Self {
            until: Instant::now() + Duration::from_secs(15),
            sent: Mutex::new(vec![None; PACKETS]),
            arrived: Mutex::new(vec![None; PACKETS]),
        }
    }

    async fn speaks(&self, phone: &PeerSip, payload: u8) {
        let mut next = Instant::now();
        for number in 0..PACKETS {
            if number == LOST {
                phone
                    .rtp_sequence
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            } else {
                // The number, and its opposite, so that no number looks like
                // another sound of the test.
                let samples = std::array::from_fn(|i| {
                    let bit = number >> (i / 8 % BITS) & 1 == 1;
                    if bit != (i / 8 >= BITS && i < 16 * BITS) {
                        0x80
                    } else {
                        0x00
                    }
                });
                self.sent.lock().unwrap()[number] = Some(Instant::now());
                phone.send_rtp_frame(payload, &samples).await;
            }
            next += Duration::from_millis(20);
            tokio::time::sleep_until(next).await;
        }
    }

    #[cfg(feature = "test-support")]
    async fn hears(&self, phone: &PeerSip, payload: u8) {
        let mut bytes = [0; 4096];
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(self.until, phone.media.recv_from(&mut bytes)).await
        {
            if let Some(data) = sip_rtp_payload(&bytes[..n], payload) {
                self.heard(data);
            }
        }
    }

    fn heard(&self, data: &[u8]) {
        // Both codecs keep the sign of a loud sample in the highest bit.
        let high = |bit: usize| data.get(bit * 8 + 4).is_some_and(|b| b & 0x80 != 0);
        let numbered = (0..160 / 8 - BITS).all(|bit| high(bit) != high(bit + BITS));
        let number = (0..BITS).fold(0, |sum, bit| sum | usize::from(high(bit)) << bit);
        if numbered && number < PACKETS {
            self.arrived.lock().unwrap()[number].get_or_insert_with(Instant::now);
        }
    }

    fn arrived_in_time(&self, way: &str) {
        let (sent, arrived) = (self.sent.lock().unwrap(), self.arrived.lock().unwrap());
        let delay = |number: usize| Some(arrived[number]? - sent[number]?);
        let middle = |numbers: std::ops::Range<usize>| {
            let mut delays: Vec<_> = numbers.filter_map(delay).collect();
            delays.sort();
            delays.get(delays.len() / 2).copied()
        };
        let before = middle(LOST - 50..LOST).expect("sound before the lost packet");
        let after = middle(PACKETS - 50..PACKETS);
        let missing = (0..PACKETS).filter(|n| delay(*n).is_none()).count();
        eprintln!("{way}: delay {before:?} before, {after:?} at the end, {missing} missing");
        let after = after.expect("sound at the end");
        assert!(
            after < before + Duration::from_millis(150),
            "{way}: the sound fell behind, from {before:?} to {after:?}"
        );
        // Beside the lost one, a few may go while the gap is closed.
        assert!(missing <= 5, "{way}: {missing} packets never arrived");
    }
}
