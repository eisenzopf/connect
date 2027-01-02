//! Somebody is removed from a call, and the change takes a moment to save.
//! Until it is saved no route of the call may carry sound. Those who stay must
//! get what was said in that moment afterwards. Nothing that the removed person
//! said in it may be heard, then or later.
use super::later_guest::hear;
use super::*;
use connect_protocol::membership::{MembershipAction, MembershipRequest};
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use tokio::time::Instant;

const GONE: usize = 2;
const REMOVAL: &str = "removed-while-others-talk";
/// Three frames long, and well below the 200 ms that a packet may live.
pub(super) const SAVING: Duration = Duration::from_millis(60);
pub(super) const FRAMES: usize = 75;

/// What the removed person's device sends meanwhile.
#[derive(Clone, Copy, PartialEq)]
enum Device {
    Off,
    Silence,
}

struct Talk {
    /// The marked frames that reached the listener: number and arrival.
    heard: Vec<(usize, Instant)>,
    /// When the change was committed and the call did not know it yet.
    saved: Instant,
}

pub(super) fn packet(peer: &mut Peer, index: usize, payload: Vec<u8>) -> Vec<u8> {
    peer.sequence += 1;
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: peer.handle,
        seq: peer.sequence,
        rtp: RtpMediaPayload {
            payload: payload.into(),
            payload_type: 0,
            sequence_number: peer.sequence as u16,
            timestamp: peer.sequence * FRAME as u32,
            ssrc: audio_probe_ssrc(index),
        },
    })
    .unwrap()
    .to_vec()
}

/// A call of three in which `PA` has chosen to hear the other two.
async fn call_of_three() -> (Fixture, Vec<Peer>, String) {
    let (f, mut peers, cid) = public_call().await;
    let gone = enroll(&f, &mut peers[PA].client, &cid, "gone", 241, true).await;
    peers.push(gone);
    hear(&f, &mut peers, &cid, PA, &[RA, GONE], "hears-both").await;
    probe(&mut peers, RA, &[PA], "one-who-stays").await;
    probe(&mut peers, GONE, &[PA], "one-who-goes").await;
    (f, peers, cid)
}

/// Remove somebody, in the middle of a talk that starts now, and let the
/// Store take `SAVING` to know that it is saved. Returns when that time began.
pub(super) async fn removed_slowly(
    f: &Fixture,
    token: &str,
    cid: &str,
    participant: &str,
) -> Instant {
    let store = &f.server.store;
    let manager = store.authenticate(token).unwrap().credential_id;
    let request = MembershipRequest {
        operation_id: REMOVAL.into(),
        conversation_id: cid.into(),
        expected_revision: store.membership_snapshot(&manager, cid).unwrap().revision,
        change: MembershipAction::Remove {
            participant_id: participant.into(),
            reason: None,
        },
    };
    let service = f.server.service.clone();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (committed, release) = store.hold_committed_change_for_test(REMOVAL);
    let change = tokio::spawn(async move { service.execute_membership(manager, request).await });
    tokio::time::timeout(Duration::from_secs(5), committed)
        .await
        .expect("the removal was not saved")
        .unwrap();
    let saved = Instant::now();
    tokio::time::sleep(SAVING).await;
    release.send(()).unwrap();
    change.await.unwrap().unwrap();
    saved
}

/// Everybody who stays heard every frame, and none before the change was made.
pub(super) fn assert_kept(who: &str, heard: &[(usize, Instant)], saved: Instant) {
    let numbers: std::collections::BTreeSet<_> = heard.iter().map(|(n, _)| *n).collect();
    // The talk's own first and last frame are faded, so their number is unsure.
    let missed: Vec<_> = (2..FRAMES - 2).filter(|n| !numbers.contains(n)).collect();
    let during = heard
        .iter()
        .filter(|(_, at)| *at > saved + Duration::from_millis(20) && *at < saved + SAVING);
    let during: Vec<_> = during.map(|(n, _)| *n).collect();
    let longest = heard.windows(2).map(|w| w[1].1 - w[0].1).max();
    println!(
        "kept sound, {who}: {} frames, missed {missed:?}, heard while saving {during:?}, longest gap {longest:?}",
        heard.len()
    );
    assert!(missed.is_empty(), "the removal cost {who} {missed:?}");
    assert!(during.is_empty(), "sound passed before the change was made");
}

/// `source` talks to `PA` for a second and a half. In the middle of that,
/// `GONE` is removed.
async fn talk_across(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    source: usize,
    device: Device,
) -> Talk {
    let gone = peers[GONE].participant.clone();
    let removal = removed_slowly(f, &f.client.credential, cid, &gone);
    let talk = async {
        let mut heard = Vec::new();
        let mut number = 0;
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        let until = Instant::now() + Duration::from_millis(20 * FRAMES as u64 + 500);
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(until) => break heard,
                _ = tick.tick() => {
                    // A device whose connection was ended cannot send.
                    if device == Device::Silence {
                        let quiet = packet(&mut peers[GONE], GONE, vec![0xff; FRAME]);
                        let _ = peers[GONE].client.send_native_media_datagram(&quiet);
                    }
                    if number < FRAMES {
                        let marked = packet(&mut peers[source], source, numbered_frame(number));
                        let sent = peers[source].client.send_native_media_datagram(&marked);
                        assert!(source == GONE || sent.is_ok(), "{sent:?}");
                        number += 1;
                    }
                }
                bytes = peers[PA].client.receive_native_media_datagram() => {
                    let now = Instant::now();
                    let packet = unpack_rtp_datagram(&bytes.unwrap()).unwrap();
                    let payload = &packet.rtp.payload;
                    if payload.iter().any(|b| !matches!(*b, 0xff | 0x7f)) {
                        heard.push((frame_number(payload), now));
                    }
                }
            }
        }
    };
    let (heard, saved) = tokio::join!(talk, removal);
    Talk { heard, saved }
}

async fn others_keep_their_sound(device: Device) {
    let (f, mut peers, cid) = call_of_three().await;
    let talk = talk_across(&f, &mut peers, &cid, RA, device).await;
    assert_kept("the listener", &talk.heard, talk.saved);
    peers[GONE].live = false;
    probe(&mut peers, RA, &[PA], "afterwards").await;
    probe(&mut peers, PA, &[RA], "afterwards-back").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_costs_those_who_stay_no_sound() {
    others_keep_their_sound(Device::Off).await;
}

/// The ordinary case: a microphone sends whether or not somebody speaks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_costs_those_who_stay_no_sound_beside_an_open_microphone() {
    others_keep_their_sound(Device::Silence).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_person_is_not_heard_from_the_moment_the_removal_is_saved() {
    let (f, mut peers, cid) = call_of_three().await;
    let talk = talk_across(&f, &mut peers, &cid, GONE, Device::Off).await;
    let before = talk.heard.iter().filter(|(_, at)| *at < talk.saved).count();
    assert!(before > 15, "the talk was not heard at all: {before}");
    // One frame can be on its way to the listener already.
    let late = talk
        .heard
        .iter()
        .filter(|(_, at)| *at > talk.saved + Duration::from_millis(20));
    let late: Vec<_> = late.map(|(n, at)| (*n, *at - talk.saved)).collect();
    println!("removed person: {before} frames before, {late:?} after");
    assert!(late.is_empty(), "heard after the removal: {late:?}");
    peers[GONE].live = false;
    probe(&mut peers, RA, &[PA], "afterwards").await;
    end_disjoint_private_fixture(f, peers, cid).await;
}
