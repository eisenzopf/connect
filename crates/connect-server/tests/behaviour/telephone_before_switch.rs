//! A call that moves to a phone, before and after the switch: what the phone
//! may hear and send, and who may still ask for the move while it is prepared.
use super::*;

/// Everything the phone's audio socket received within `within`: frames with
/// sound in the agreed PCMU, and packets of any other payload type.
async fn phone_receives(phone: &Phone, within: Duration) -> (usize, usize) {
    let until = Instant::now() + within;
    let mut bytes = [0; 4096];
    let (mut sound, mut other) = (0, 0);
    while let Ok(Ok((n, _))) =
        tokio::time::timeout_at(until, phone.media.recv_from(&mut bytes)).await
    {
        let packet = &bytes[..n];
        // RTCP shares the socket and carries no sound.
        if n < 12 || packet[0] >> 6 != 2 || (200..=211).contains(&packet[1]) {
            continue;
        }
        if packet[1] & 0x7f == 0 {
            sound += usize::from(audible(&packet[12..]));
        } else {
            other += 1;
        }
    }
    (sound, other)
}

/// Both native devices speak for about a second. Returns what the phone got.
async fn both_speak_to_the_phone(call: &mut Call, phone: &Phone) -> (usize, usize) {
    phone.drain().await;
    let speaking = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for _ in 0..50 {
            tick.tick().await;
            let _ = call.remote.speak();
            let _ = call.old.speak();
        }
    };
    let ((), got) = tokio::join!(speaking, phone_receives(phone, Duration::from_millis(1300)));
    got
}

/// Datagrams with sound that reach `listener` within `within`, whatever
/// their payload type, from anybody but `known`, the stream of the other
/// native device.
async fn strange_sound(listener: &mut Party, known: Option<u16>, within: Duration) -> usize {
    use rvoip_uctp::substrate::{observe_native_media_datagram, ObservedNativeMediaDatagram};
    let until = Instant::now() + within;
    let mut heard = 0;
    while let Ok(Ok(bytes)) =
        tokio::time::timeout_at(until, listener.client.receive_native_media_datagram()).await
    {
        let Ok(ObservedNativeMediaDatagram::Rtp(packet)) = observe_native_media_datagram(&bytes)
        else {
            continue;
        };
        let stream = packet.stream_local_id;
        let rtp = packet.rtp.into_packet();
        // Silence is 0xff or 0x7f in mu-law and 0xd5 or 0x55 in A-law.
        let loud = rtp
            .payload
            .iter()
            .any(|v| !matches!(*v, 0xff | 0x7f | 0xd5 | 0x55));
        heard += usize::from(loud && Some(stream) != known);
    }
    heard
}

/// The phone speaks for about a second while nobody else does. Returns the
/// sound that reached the other person and the person's own old device.
async fn the_phone_speaks(call: &mut Call, phone: &Phone) -> (usize, usize) {
    drain(&mut call.remote).await;
    drain(&mut call.old).await;
    let speaking = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for _ in 0..50 {
            tick.tick().await;
            phone.speak().await;
        }
    };
    let within = Duration::from_millis(1300);
    let ((), remote, old) = tokio::join!(
        speaking,
        strange_sound(&mut call.remote, None, within),
        strange_sound(&mut call.old, None, within)
    );
    (remote, old)
}

/// The phone has answered and its line is prepared, but the call has not
/// moved yet: the phone hears nobody, and nobody hears the phone. That holds
/// while the line is still muted and after it was made ready for the switch.
/// Once the call has moved, both directions carry sound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phone_that_answered_hears_nobody_and_is_heard_by_nobody_until_the_call_has_moved() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let id = "quiet-before-switch";
    let pause = host
        .server()
        .service
        .pause_canonical_telephone_muted_activation_for_test(id)
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, id).await;
    tokio::time::timeout(Duration::from_secs(10), pause.entered())
        .await
        .expect("the phone's line was never muted");
    assert!(route.phone.received(Method::Ack), "the phone answered");
    for stage in ["muted", "ready for the switch"] {
        assert_eq!(
            both_speak_to_the_phone(&mut call, &route.phone).await,
            (0, 0),
            "{stage}: the phone heard the call"
        );
        assert_eq!(
            the_phone_speaks(&mut call, &route.phone).await,
            (0, 0),
            "{stage}: the call heard the phone"
        );
        pause.release();
    }
    let waiting = poll_status(&mut transfer.controller, &transfer.command).await;
    assert!(
        !terminal(&state_of(&waiting)),
        "the move ended by itself: {}",
        state_of(&waiting)
    );
    natives_still_talk(&mut call, "while the phone waits").await;
    let done = answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command).await;
    assert_eq!(state_of(&done), "completed");
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    close(call).await;
    host.finish().await;
}

/// One RTP packet from the phone's audio port with another payload type.
fn foreign_packet(payload_type: u8, sequence: u16, frame: &[u8]) -> Vec<u8> {
    let mut packet = vec![0x80, payload_type];
    packet.extend_from_slice(&sequence.to_be_bytes());
    packet.extend_from_slice(&(u32::from(sequence) * 160).to_be_bytes());
    // The phone's own source, as `Phone::speak` sends it.
    packet.extend_from_slice(&0x7068_6f6eu32.to_be_bytes());
    packet.extend_from_slice(frame);
    packet
}

/// The call with the phone agreed on PCMU. Sound the phone sends in another
/// coding (A-law, or a payload type nobody named) reaches nobody; its PCMU
/// is heard before and after. The phone itself is sent PCMU only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phone_is_heard_only_in_the_coding_its_call_agreed_on() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (_transfer, _phone) = transfer_to_phone(&host, &call, &route, "agreed-coding").await;
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);

    // Where the server sends the phone's audio from is where it listens.
    route.phone.drain().await;
    let _ = call.remote.speak();
    let mut bytes = [0; 4096];
    let (_, server) = tokio::time::timeout(
        Duration::from_secs(2),
        route.phone.media.recv_from(&mut bytes),
    )
    .await
    .expect("no audio reached the phone")
    .unwrap();

    // A-law silence is 0xd5; this frame is loud in both codings.
    let frame = marked_frame();
    for (payload_type, first) in [(8u8, 2000u16), (96, 2100)] {
        drain(&mut call.remote).await;
        let speaking = async {
            let mut tick = tokio::time::interval(Duration::from_millis(20));
            for n in 0..50 {
                tick.tick().await;
                let packet = foreign_packet(payload_type, first + n, &frame);
                route.phone.media.send_to(&packet, server).await.unwrap();
            }
        };
        let ((), heard) = tokio::join!(
            speaking,
            strange_sound(&mut call.remote, None, Duration::from_millis(1300))
        );
        assert_eq!(
            heard, 0,
            "sound of payload type {payload_type} reached the other person"
        );
    }
    let (sound, other) = both_speak_to_the_phone(&mut call, &route.phone).await;
    assert!(sound > 30, "the phone hears the call in PCMU: {sound}");
    assert_eq!(other, 0, "the phone was sent another coding");
    assert!(
        hears_phone(&route.phone, &mut call.remote).await > 30,
        "the phone's own coding is still heard afterwards"
    );
    close(call).await;
    host.finish().await;
}

/// The credential that asked for the move is revoked while the phone rings,
/// and in a second call after the phone answered. The move never completes,
/// the phone is released and the two devices keep talking.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_a_phone_stops_when_whoever_asked_for_it_is_revoked() {
    for answers in [false, true] {
        let case = if answers { "answered" } else { "ringing" };
        let mut host = Host::start("EdDSA").await;
        let route = configure_phone(&mut host, Phone::new(answers).await).await;
        let mut call = establish_call(&host).await;
        let id = format!("asker-revoked-{case}");
        let transfer = start_transfer(&host, &call, &route, &id).await;
        // Another credential of the same person reads the result.
        let mut reader = Controller::open(&host, REPLACE_OPS).await;
        route.phone.wait_for_call(Duration::from_secs(10)).await;
        if answers {
            assert!(
                route
                    .phone
                    .wait_for(Method::Ack, Duration::from_secs(5))
                    .await,
                "answer acknowledged"
            );
        }
        let before = reader.status(&transfer.command).await.unwrap();
        assert!(
            !terminal(&state_of(&before)),
            "{case}: {}",
            state_of(&before)
        );
        host.revoke(&transfer.controller.token).await;
        let revoked = Instant::now();
        let done = if answers {
            // The right digits cannot confirm a move nobody may ask for.
            answer_and_confirm(&route.phone, &mut reader, &transfer.command).await
        } else {
            wait_terminal(&mut reader, &transfer.command).await
        };
        let took = revoked.elapsed();
        observe(&id, format!("{} after {took:?}", state_of(&done)));
        // The revocation itself stops the move. A move that only ends when
        // the phone has rung out (ten seconds) was not stopped by it.
        assert!(
            took < Duration::from_secs(3),
            "{case}: the move went on for {took:?} after whoever asked was revoked"
        );
        assert_eq!(done.record_id, before.record_id, "{case}");
        assert_ne!(state_of(&done), "completed", "{case}");
        assert!(done.result.is_none(), "{case}");
        let released = if answers { Method::Bye } else { Method::Cancel };
        assert!(
            route.phone.wait_for(released, Duration::from_secs(5)).await,
            "the {case} phone must be released"
        );
        assert_eq!(route.phone.calls(), 1, "{case}");
        assert_eq!(
            topology_revision(&transfer.reader, &call.cid).await,
            transfer.command.expected_revision,
            "{case}"
        );
        natives_still_talk(&mut call, "after whoever asked was revoked").await;
        close(call).await;
        host.finish().await;
    }
}

/// The phone keys the last digit of its confirmation in a moment in which the
/// sound path owns the phone's control metadata. The server looks at that
/// key again as soon as the metadata is free, instead of giving the move up:
/// the move completes and both hear each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmation_keyed_in_a_busy_moment_still_moves_the_call() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let id = "busy-confirmation";
    let held = host.server().service.hold_phone_confirmation_for_test(
        id,
        CONFIRMATION[2],
        Duration::from_millis(300),
    );
    let mut transfer = start_transfer(&host, &call, &route, id).await;
    let done = answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command).await;
    assert_eq!(
        held.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the busy moment never happened"
    );
    assert_eq!(
        state_of(&done),
        "completed",
        "{}",
        serde_json::to_value(&done).unwrap()
    );
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    close(call).await;
    host.finish().await;
}

/// The phone keys the rest of its confirmation while the sound path owns the
/// phone's control metadata: the first key is held back for 250 ms, and the
/// two keys after it arrive in that time. The phone library must keep them,
/// in their order, until the metadata is free, and not hang the phone up:
/// the move completes and both hear each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_that_arrive_in_a_busy_moment_still_move_the_call() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let id = "busy-keys";
    let held = host.server().service.hold_phone_confirmation_for_test(
        id,
        CONFIRMATION[0],
        Duration::from_millis(250),
    );
    let mut transfer = start_transfer(&host, &call, &route, id).await;
    let done = answer_and_confirm(&route.phone, &mut transfer.controller, &transfer.command).await;
    assert_eq!(
        held.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the busy moment never happened"
    );
    assert_eq!(
        state_of(&done),
        "completed",
        "{}",
        serde_json::to_value(&done).unwrap()
    );
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    close(call).await;
    host.finish().await;
}
