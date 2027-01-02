//! The call was moved to a phone, and then somebody else is removed from the
//! conversation. The change takes a moment to save. The person on the phone and
//! the one on their device lose no sound of each other meanwhile.
use super::*;

#[path = "numbered_sound.rs"]
mod numbered_sound;
use numbered_sound::*;

/// Later than anything the phone has said before, and then 20 ms a frame.
const FIRST_STAMP: u32 = 1 << 24;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_after_a_move_to_a_phone_costs_those_who_stay_no_sound() {
    let mut m = Moved::new().await;
    let store = &m.host.server().store;
    let actor = store.authenticate(&m.person.config.credential).unwrap();
    let gone = actor.identity_id;
    m.route.phone.drain().await;
    drain(&mut m.call.remote).await;
    let (phone, remote) = (&m.route.phone, &mut m.call.remote);
    let (mut by_phone, mut by_remote) = (Vec::new(), Vec::new());
    let talk = async {
        let mut sent = 0;
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        let until = tokio::time::Instant::now() + Duration::from_millis(20 * FRAMES as u64 + 500);
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(until) => break,
                _ = tick.tick() => if sent < FRAMES {
                    let time = FIRST_STAMP + 160 * sent as u32;
                    phone.speak_frame(&numbered(sent), time).await;
                    send_numbered(remote, sent);
                    sent += 1;
                },
                heard = phone.hear() => by_phone.push(number(&heard)),
                bytes = remote.client.receive_native_media_datagram() => {
                    by_remote.extend(heard_number(&bytes.unwrap()));
                }
            }
        }
    };
    tokio::join!(talk, removed_slowly(&m.host, &m.call.cid, &gone));
    assert_all_heard([
        ("the person on the phone", by_phone),
        ("the person on a device", by_remote),
    ]);
    m.finish().await;
}
