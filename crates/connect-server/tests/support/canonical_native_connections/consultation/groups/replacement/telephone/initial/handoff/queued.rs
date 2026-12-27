//! Sound that is on its way when the call changes hands.
use super::*;

/// How long sound from before the switch may still come out.
const LIMIT: Duration = Duration::from_millis(200);

fn is_marked(payload: &[u8]) -> bool {
    payload.iter().any(|b| !matches!(*b, 0xff | 0x7f))
}

/// The former agent talks on through the switch, five times faster than sound
/// plays, so every queue to the phone is full. The phone talks too.
fn talk_ahead(peer: &mut Peer) -> bool {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    (0..5).all(|_| {
        peer.sequence += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: peer.handle,
            seq: peer.sequence,
            rtp: RtpMediaPayload {
                payload: vec![0x80; 160].into(),
                payload_type: 0,
                sequence_number: peer.sequence as u16,
                timestamp: peer.sequence as u32 * 160,
                ssrc: audio_probe_ssrc(GIVES),
            },
        })
        .unwrap();
        peer.client.send_native_media_datagram(&packet).is_ok()
    })
}

pub(super) async fn over_the_switch(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut [Peer],
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
) {
    let pause = f
        .server
        .service
        .pause_canonical_handoff_recording_for_test(&command.operation_id)
        .unwrap();
    let begins = tokio::time::Instant::now() + Duration::from_millis(600);
    let switch = async {
        tokio::time::sleep_until(begins).await;
        controller.transition(command.clone()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(8), pause.entered())
            .await
            .unwrap();
        tokio::time::Instant::now()
    };
    tokio::pin!(switch);
    let mut switched: Option<tokio::time::Instant> = None;
    let (mut before, mut late) = ([0, 0], [Vec::new(), Vec::new()]);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut bytes = [0; 4096];
    let mut connected = true;
    while switched.is_none_or(|at| at.elapsed() < Duration::from_secs(1)) {
        let at = tokio::select! {
            now = &mut switch, if switched.is_none() => {
                switched = Some(now);
                continue;
            }
            _ = tick.tick() => {
                let _ = talk_ahead(&mut peers[GIVES]);
                phone.send_rtp_marker(0, 16).await;
                continue;
            }
            packet = phone.media.recv_from(&mut bytes) => {
                let (n, _) = packet.unwrap();
                if !sip_rtp_payload(&bytes[..n], 0).is_some_and(is_marked) {
                    continue;
                }
                0
            }
            packet = peers[GIVES].client.receive_native_media_datagram(), if connected => {
                let Ok(packet) = packet else {
                    connected = false;
                    continue;
                };
                let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&packet).unwrap();
                if !is_marked(&packet.rtp.payload) {
                    continue;
                }
                1
            }
        };
        match switched {
            None => before[at] += 1,
            Some(switched) if switched.elapsed() > LIMIT => late[at].push(switched.elapsed()),
            Some(_) => {}
        }
    }
    let [to_the_phone, to_the_agent] = before;
    assert!(
        to_the_phone > 10 && to_the_agent > 10,
        "both talked before the switch: {before:?}"
    );
    assert!(late.iter().all(Vec::is_empty), "after {LIMIT:?}: {late:?}");
    pause.release();
}
