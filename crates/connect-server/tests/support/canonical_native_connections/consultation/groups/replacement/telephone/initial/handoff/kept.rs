//! Somebody else is removed from the call of a phone and an agent, and the
//! change takes a moment to save. The phone and the agent lose no sound.
use super::*;
use kept_sound::{assert_kept, packet, removed_slowly, FRAMES};
use rvoip_uctp::substrate::unpack_rtp_datagram;
use tokio::time::Instant;

pub(super) const SIGNAL: &str = "another-is-removed";
const LATE: usize = 3;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_phone_and_its_agent_lose_no_sound_while_another_is_removed() {
    run(SIGNAL).await;
}

fn marked(payload: &[u8]) -> Option<(usize, Instant)> {
    let loud = payload.iter().any(|b| !matches!(*b, 0xff | 0x7f));
    loud.then(|| (frame_number(payload), Instant::now()))
}

pub(super) async fn exercise(f: Fixture, phone: PeerSip, mut peers: Vec<Peer>, cid: &str) {
    stopped::forget_what_arrived(&phone, &mut peers).await;
    let token = peers[GIVES].config.as_ref().unwrap().credential.clone();
    let gone = peers[LATE].participant.clone();
    let agent = &mut peers[GIVES];
    let (mut by_agent, mut by_phone) = (Vec::new(), Vec::new());
    let talk = async {
        let mut number = 0;
        let mut bytes = [0; 4096];
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        let until = Instant::now() + Duration::from_millis(20 * FRAMES as u64 + 500);
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(until) => break,
                _ = tick.tick() => if number < FRAMES {
                    let frame = numbered_frame(number);
                    phone.send_rtp_frame(0, frame[..].try_into().unwrap()).await;
                    let sent = packet(agent, GIVES, frame);
                    agent.client.send_native_media_datagram(&sent).unwrap();
                    number += 1;
                },
                got = agent.client.receive_native_media_datagram() => {
                    let got = unpack_rtp_datagram(&got.unwrap()).unwrap();
                    by_agent.extend(marked(&got.rtp.payload));
                }
                got = phone.media.recv_from(&mut bytes) => {
                    let (length, _) = got.unwrap();
                    by_phone.extend(sip_rtp_payload(&bytes[..length], 0).and_then(marked));
                }
            }
        }
    };
    let ((), saved) = tokio::join!(talk, removed_slowly(&f, &token, cid, &gone));
    assert_kept("the agent", &by_agent, saved);
    assert_kept("the phone", &by_phone, saved);
    for peer in &mut peers {
        peer.client.close();
    }
    f.server.shutdown().await.unwrap();
}
