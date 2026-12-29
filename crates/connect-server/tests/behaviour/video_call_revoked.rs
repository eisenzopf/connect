//! A plain call of two people with sound and picture, no device move. The
//! login of one of them is revoked. Their sound and picture stop reaching the
//! other, the other's stop reaching them, and nothing the revoked login sends
//! again, with the names it used before or with new ones, brings any back.
use super::*;

/// No packet of the call arrives later than this after the revocation was
/// done. At one sound packet every 20 ms and one picture every 40 ms that is
/// at most 25 sound packets and 13 picture packets on their way.
const BOUND: Duration = Duration::from_millis(500);
const BOTH: [(usize, usize); 2] = [(0, 1), (1, 0)];
const REVOKED: usize = 0;
const STAYS: usize = 1;

/// What one device received: packets with audible sound, and packets of a
/// picture, whole or not.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Packets {
    sound: usize,
    picture: usize,
}

impl Packets {
    fn count(&mut self, bytes: &[u8]) {
        if let Some((_, payload, _)) = pcmu_payload(bytes) {
            self.sound += usize::from(audible(&payload));
            return;
        }
        let tagged = observe_video_epoch_datagram(bytes).map(|p| p.rtp);
        let Ok(rtp) = tagged.or_else(|_| observe_rtp_datagram(bytes).map(|p| p.rtp)) else {
            return;
        };
        self.picture += usize::from(rtp.packet().header.payload_type == 96);
    }
}

/// The device speaks and shows its picture for `time` and counts what arrives.
async fn sends_and_counts(person: &mut Person, time: Duration) -> Packets {
    let until = Instant::now() + time;
    let mut got = Packets::default();
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut frames = 0u32;
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(until) => return got,
            _ = tick.tick() => {
                let _ = person.party.speak();
                frames += 1;
                if frames % PICTURE_EVERY == 0 {
                    person.show();
                }
            }
            received = read(&mut person.party.client, &mut person.video) => match received {
                Ok(bytes) => got.count(&bytes),
                // A device that lost the call receives nothing more.
                Err(_) => tokio::time::sleep(AUDIO_FRAME_PERIOD).await,
            },
        }
    }
}

/// Both devices send for `time`. What each of them received.
async fn both_send(room: &mut Room, time: Duration) -> [Packets; 2] {
    let (first, second) = room.people.split_at_mut(1);
    let (a, b) = tokio::join!(
        sends_and_counts(&mut first[0], time),
        sends_and_counts(&mut second[0], time)
    );
    [a, b]
}

/// Send one command and say how it was refused. An answer, a new offer from
/// the server or a result that is not a refusal fails the test.
async fn refused(
    client: &mut CanonicalClient,
    what: &str,
    command: &str,
    payload: &Value,
    scope: &CommandScope,
) -> String {
    if let Err(error) = client
        .send_value(command, payload.clone(), scope.clone())
        .await
    {
        return format!("not sent: {error}");
    }
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        let frame = match tokio::time::timeout_at(until, client.receive()).await {
            Err(_) => panic!("{what}: neither answered nor refused"),
            Ok(Err(error)) => return format!("connection: {error}"),
            Ok(Ok(frame)) => frame,
        };
        match frame.kind() {
            "error" => return format!("error: {}", frame.original()["payload"]),
            "connection.answer" | "connection.offer" => {
                panic!(
                    "{what}: the server negotiated media: {:?}",
                    frame.original()
                )
            }
            "operation.updated" => {
                let state = frame.original()["payload"]["state"].to_string();
                assert!(
                    ["\"rejected\"", "\"failed\""].contains(&state.as_str()),
                    "{what}: {:?}",
                    frame.original()
                );
                return format!("operation {state}");
            }
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_login_loses_sound_and_picture_both_ways_and_cannot_get_them_back() {
    // Opening the room has shown that each hears and sees the other.
    let mut room = Room::open(2, &BOTH, &BOTH).await;
    let flowing = both_send(&mut room, Duration::from_secs(1)).await;
    for got in flowing {
        assert!(got.sound >= 25 && got.picture >= 12, "before: {flowing:?}");
    }

    room.host.revoke(&room.people[REVOKED].credential).await;
    let on_their_way = both_send(&mut room, BOUND).await;
    let after = both_send(&mut room, Duration::from_secs(2)).await;
    println!(
        "REVOKED-IN-A-VIDEO-CALL before={flowing:?} within_bound={on_their_way:?} after={after:?}"
    );
    for got in on_their_way {
        assert!(got.sound <= 25 && got.picture <= 13, "{on_their_way:?}");
    }
    assert_eq!(
        after[STAYS],
        Packets::default(),
        "sound or picture of the revoked login still reached the other person"
    );
    assert_eq!(
        after[REVOKED],
        Packets::default(),
        "the other person's sound or picture still reached the revoked login"
    );

    // What the revoked login sent to get its sound and picture, sent again:
    // with the same operation names and with new ones, on the connection it
    // had and on a new one opened with the same login.
    let cid = room.cid.clone();
    let (name, voice, camera) = {
        let p = &room.people[REVOKED];
        (
            p.party.connection.clone(),
            p.voice.clone(),
            p.camera.clone(),
        )
    };
    let offer = json!({"substrate":"quic","capabilities":can(),"streams_offered":[
        {"id":voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
        {"id":camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}
    ]});
    let wanted = json!({"subscriptions":[
        {"strm_id":room.people[STAYS].voice},
        {"strm_id":room.people[STAYS].camera}
    ]});
    let scope = |operation: String, revision: u64| CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(name.clone()),
        operation_id: Some(operation),
        expected_revision: Some(revision),
    };
    let replays = [
        (
            "the same offer",
            "connection.offer",
            &offer,
            scope(format!("{name}-offer"), 0),
        ),
        (
            "a new offer",
            "connection.offer",
            &offer,
            scope(format!("{name}-offer-again"), 0),
        ),
        (
            "the same choice",
            "stream.subscribe",
            &wanted,
            scope(format!("{name}-selects-1"), 1),
        ),
        (
            "a new choice",
            "stream.subscribe",
            &wanted,
            scope(format!("{name}-selects-again"), 1),
        ),
    ];
    for (what, command, payload, scope) in &replays {
        let client = &mut room.people[REVOKED].party.client;
        let how = refused(
            client,
            &format!("{what}, old connection"),
            command,
            payload,
            scope,
        )
        .await;
        println!("REVOKED-IN-A-VIDEO-CALL {what}, old connection: {how}");
    }
    let mut again = room.host.owner.clone();
    again.identity_id = room.people[REVOKED].identity.clone();
    again.credential = room.people[REVOKED].credential.clone();
    again.device_id = format!("{name}-device");
    again.signing_key_id = format!("{name}-key");
    again.signing_private_key = room.host.temp.path().join(format!("{name}.der"));
    match CanonicalClient::open(again).await {
        Err(error) => println!("REVOKED-IN-A-VIDEO-CALL new connection refused: {error}"),
        Ok(mut client) => {
            for (what, command, payload, scope) in &replays {
                let what = format!("{what}, new connection");
                let how = refused(&mut client, &what, command, payload, scope).await;
                println!("REVOKED-IN-A-VIDEO-CALL {what}: {how}");
            }
        }
    }

    let still = both_send(&mut room, Duration::from_secs(1)).await;
    assert_eq!(
        still,
        [Packets::default(); 2],
        "sound or picture came back after the revoked login asked again"
    );
    // The person who stays can still read the call with their own login.
    println!("REVOKED-IN-A-VIDEO-CALL the call is {}", room.state().await);
    room.close().await;
}
