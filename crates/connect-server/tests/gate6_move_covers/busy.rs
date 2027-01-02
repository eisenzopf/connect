//! The database is busy before the switch, while a browser with picture moves to
//! another device. It is free again when the switch itself is saved.
use super::*;

/// Longer than any silence or standstill that the test lets pass.
const HELD: Duration = Duration::from_millis(600);

#[derive(Clone, Copy, Debug)]
enum Busy {
    /// The server's own connection is in an exclusive transaction.
    Store,
    /// Another writer stands in the database file.
    Writer,
}

/// The database is busy from now on, for `HELD`.
async fn hold(f: &Fixture, busy: Busy) -> tokio::task::JoinHandle<()> {
    let (holds, begun) = tokio::sync::oneshot::channel();
    let store = f.server.store.clone();
    let held = tokio::task::spawn_blocking(move || match busy {
        Busy::Store => store
            .with_exclusive_sql_held_for_test(|| {
                holds.send(()).unwrap();
                std::thread::sleep(HELD);
            })
            .unwrap(),
        Busy::Writer => {
            let database = rusqlite::Connection::open(store.path()).unwrap();
            database.busy_timeout(Duration::from_secs(2)).unwrap();
            database.execute_batch("BEGIN IMMEDIATE").unwrap();
            holds.send(()).unwrap();
            std::thread::sleep(HELD);
            database.execute_batch("ROLLBACK").unwrap();
        }
    });
    begun.await.unwrap();
    held
}

/// Say `message` while the database is busy, and the same again for as long as
/// the answer is that it is busy. Returns what was answered in the end.
async fn said_while_busy(f: &Fixture, busy: Busy, ws: &mut Peer, message: Value) -> Value {
    let what = message["payload"]["replacement_preparation"]["profile"].clone();
    let held = hold(f, busy).await;
    let asked = Instant::now();
    let mut refused = 0;
    let answer = loop {
        let id = ws.send(renew(message.clone()), true).await;
        if refused == 0 {
            assert!(!held.is_finished(), "{what} did not meet the busy database");
        }
        let answer = loop {
            let answer = ws.read().await;
            assert_eq!(answer.original()["in_reply_to"], id);
            if answer.kind() != "operation.updated" {
                break answer.original().clone();
            }
        };
        if answer["type"] != "error" {
            break answer;
        }
        let problem = public_problem(&answer["payload"]);
        assert!(
            ready_response_is_uncertain(&problem) && asked.elapsed() < Duration::from_secs(5),
            "{busy:?}, {what}: {answer:?}"
        );
        refused += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    eprintln!(
        "CONTRACT-OBSERVATION {busy:?} held for {HELD:?}: {what} answered after {:?}, {refused} times busy before",
        asked.elapsed()
    );
    held.await.unwrap();
    answer
}

/// The longest time in which a person got no further sound, and no further
/// picture, from now until `stop`.
fn watch_standstill(
    people: Vec<Arc<Mutex<Got>>>,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<Vec<[Duration; 2]>> {
    tokio::spawn(async move {
        let count = |got: &Mutex<Got>| {
            let got = got.lock().unwrap();
            [&got.sound, &got.pictures].map(|by_sender| by_sender.values().sum::<usize>())
        };
        let now = Instant::now();
        let mut last: Vec<_> = people.iter().map(|got| (count(got), [now; 2])).collect();
        let mut longest = vec![[Duration::ZERO; 2]; people.len()];
        loop {
            let ends = stop.is_cancelled();
            for (person, got) in people.iter().enumerate() {
                let (before, since) = &mut last[person];
                let seen = count(got);
                for kind in 0..2 {
                    let still = since[kind].elapsed();
                    longest[person][kind] = longest[person][kind].max(still);
                    if seen[kind] != before[kind] {
                        since[kind] = Instant::now();
                    }
                }
                *before = seen;
            }
            if ends {
                return longest;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
}

/// What a move is told to have done: its state, its record and the call's
/// revision, and how many connections the call has.
async fn outcome(
    room: &mut Room,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
) -> (Value, String, u64, usize) {
    let told = controller.transition(command.clone()).await.unwrap();
    let cid = room.cid.clone();
    let (_, record) =
        operation_reaches(controller, &cid, &command.operation_id, &["completed"]).await;
    let mover = room.mover.clone();
    let (revision, _) = session_role_snapshot(&mut room.people[1].ws, &cid, &mover).await;
    let routes = room.host.adapter().route_count();
    (json!(told.state), record, revision, routes)
}

/// The first person moves to a new browser. The database is busy when the new
/// browser gets its place, when it starts its sound and picture, and when it
/// says that it is ready, which are the steps before the switch. All four people
/// go on hearing and seeing until the switch, the move is completed once the
/// database is free, and it happened once: one new device, one switch and one
/// record, also after a repeat.
async fn moves_while_busy(room: &mut Room, busy: Busy) {
    let step = &format!("busy-{busy:?}").to_lowercase();
    let index = PEOPLE + room.retired.len();
    let identity = room.f.client.identity_id.clone();
    let (config, endpoint) = device(&room.f, &identity, step, index).await;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let key = room.f.server.store.issue(&identity, scope, until).unwrap();
    let mut http = canonical_http_config(&room.f);
    http.credential = key.token;
    let mut controller = CanonicalHttpClient::open(http).await.unwrap();
    let (cid, mover) = (room.cid.clone(), room.mover.clone());
    let (revision, _) = session_role_snapshot(&mut room.people[1].ws, &cid, &mover).await;
    let (sends, receives) = (format!("{step}-send"), format!("{step}-receive"));
    let stream = |previous: &str, replacement: &str| ReplacementVideoStream {
        previous: previous.into(),
        replacement: replacement.into(),
    };
    let old = &room.people[0];
    let submitted = TransitionCommand {
        operation_id: step.into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(old.connection.clone()),
        expected_revision: revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: room.people[3].connection.clone(),
            video: Some(ReplacementVideo {
                publications: vec![stream(&old.sends, &sends)],
                receivers: vec![stream(&old.receives, &receives)],
            }),
        },
        payload_extensions: Default::default(),
    };
    assert_eq!(room.host.adapter().route_count(), PEOPLE);
    controller.transition(submitted.clone()).await.unwrap();
    let (_, record) = operation_reaches(&mut controller, &cid, step, &["preparing"]).await;
    let candidate = format!("replacement_{record}");

    let peer = RvoipPeerConnection::new(&super::config(), PeerRole::Offerer)
        .await
        .unwrap();
    peer.add_local_audio_track().await.unwrap();
    peer.add_local_video_track().await.unwrap();
    use rtc::rtp_transceiver::{
        rtp_sender::RtpCodecKind, RTCRtpTransceiverDirection, RTCRtpTransceiverInit,
    };
    let receive_only = RTCRtpTransceiverInit {
        direction: RTCRtpTransceiverDirection::Recvonly,
        ..Default::default()
    };
    peer.peer_connection()
        .unwrap()
        .add_transceiver_from_kind(RtpCodecKind::Video, Some(receive_only))
        .await
        .unwrap();
    let sdp = peer.create_offer_and_gather().await.unwrap();
    let mut ws = Peer::open_config(&room.f, &config).await;
    let status = room.status(&mut ws, step).await;
    assert_eq!(status["state"], "preparing");
    let reservation = status["webrtc_video_receive_reservation"].clone();
    let mut offer = scoped(
        &cid,
        index,
        "connection.offer",
        step,
        0,
        json!({"substrate":"websocket+webrtc",
            "capabilities":{"audio_codecs":[{"name":"opus","params":{"sample_rate":48000,"channels":1}}],"video_codecs":[{"name":"vp8","params":{"sample_rate":90000,"channels":0}}],"max_streams_per_connection":3,"identity_assurance_offered":"identified"},
            "streams_offered":[
                {"id":format!("{step}-audio"),"kind":"audio","direction":"sendrecv","codec_preferences":["opus"]},
                {"id":sends,"kind":"video","direction":"sendrecv","codec_preferences":["vp8"]},
                {"id":receives,"kind":"video","direction":"recvonly","codec_preferences":["vp8"]}],
            "substrate_setup":{"kind":"websocket+webrtc","sdp":sdp},
            "replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":record},
            "webrtc_video_receive_reservation":reservation}),
    );
    offer["connid"] = json!(candidate);

    // Everybody is watched from before the first busy step to after the last,
    // which are all before the switch.
    room.clear();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let free = CancellationToken::new();
    let people = room.people.iter().map(|person| person.got.clone());
    let watched = watch_standstill(people.collect(), free.clone());

    // 1. The new device gets its place.
    let placed = said_while_busy(&room.f, busy, &mut ws, offer.clone()).await;
    assert_eq!(placed["type"], "ack", "{placed:?}");

    // 2. It starts.
    let mut media = offer;
    media["payload"]["replacement_preparation"]["profile"] = json!("connect-replacement-media-v1");
    let answer = said_while_busy(&room.f, busy, &mut ws, media.clone()).await;
    assert_eq!(answer["type"], "connection.answer", "{answer:?}");
    let payload = &answer["payload"];
    peer.set_remote_answer(payload["substrate_setup"]["sdp"].as_str().unwrap())
        .await
        .unwrap();
    peer.wait_connected(Duration::from_secs(5)).await.unwrap();
    let senders = vec![
        opus::producer(&peer, TONES[index]),
        video_producer(&peer, picture_of(index)),
    ];
    let got = Arc::new(Mutex::new(Got::default()));
    let mut streams = listen(receive(&peer, index).await, got.clone());
    let retained = room.sender(3);
    let until = Instant::now() + Duration::from_secs(5);
    let (samples, first) = loop {
        let seen = got.lock().unwrap().clone();
        let sound = seen.sound.get(&retained).copied().unwrap_or(0);
        if sound >= 3 && seen.pictures.contains_key(&retained) {
            break (sound * 960, seen.first[&retained].clone());
        }
        tokio::time::timeout_at(until.into(), seen.progress.notified())
            .await
            .unwrap_or_else(|_| panic!("{step}: private preview {seen:?}"));
    };
    let painted = private_marker::decode(
        first,
        &picture_of(retained),
        &format!("{step}-private"),
        room.f.temp.path(),
        private_marker::MarkerColor::Black,
        until.into(),
    )
    .await;

    // 3. It says that it is ready.
    let mut observation = payload["replacement_preparation"]["readiness"].clone();
    observation["audio"] = json!({"stream_id":format!("{step}-audio"),"decoded_samples":samples});
    observation["video"] = json!({"stream_id":reservation["preview_stream_id"],"decoded_frames":1,"painted_frames":painted,"decoded_keyframes":1,"decoder_startup":"fresh-peer-first-decoded-frame"});
    let mut ready = media;
    ready["payload"]["replacement_preparation"]["profile"] = json!("connect-replacement-ready-v1");
    ready["payload"]["replacement_preparation"]["readiness"] = observation;
    let taken = said_while_busy(&room.f, busy, &mut ws, ready.clone()).await;
    assert_eq!(taken["type"], "ack", "{taken:?}");

    free.cancel();
    let standstill = watched.await.unwrap();
    eprintln!("CONTRACT-OBSERVATION {step}: longest time without sound and picture {standstill:?}");
    for (person, longest) in standstill.iter().enumerate() {
        for (kind, longest) in ["sound", "picture"].iter().zip(longest) {
            assert!(
                *longest <= silence_limit(),
                "{step}: {person} got no {kind} for {longest:?} while the database was busy"
            );
        }
    }
    // One new device, whom nobody in the call hears or sees yet.
    assert_eq!(room.host.adapter().route_count(), PEOPLE + 1);
    for (to, person) in room.people.iter().enumerate() {
        let seen = person.got.lock().unwrap().clone();
        assert!(
            !seen.sound.contains_key(&index) && !seen.pictures.contains_key(&index),
            "{step}: {to} already receives the new device: {seen:?}"
        );
    }

    let shown = room
        .show_public(&mut ws, &peer, step, ready, got.clone())
        .await;
    streams.push(shown.unwrap_or_else(|| panic!("{step} ended early")));
    operation_reaches(&mut controller, &cid, step, &["completed"]).await;
    let new = Device {
        config,
        ws,
        peer,
        senders,
        connection: candidate,
        sends,
        receives,
        got,
        streams,
    };
    room.moved = index;
    let left = std::mem::replace(&mut room.people[0], new);
    room.retired.push(left);
    room.check(step).await;

    // One switch and one record. Asked again, the same move changes nothing.
    let once = (json!("completed"), record, revision + 1, PEOPLE);
    for asked in ["asked", "asked again"] {
        let told = outcome(room, &mut controller, &submitted).await;
        assert_eq!(told, once, "{step}: {asked}");
    }
    room.check(&format!("{step}, asked again")).await;
}

/// See [`moves_while_busy`]: once while the server's own connection to the
/// database is held, and once while another writer stands in the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_busy_before_the_switch_of_a_browser_move_with_picture_interrupts_nobody() {
    let mut room = Room::open().await;
    for busy in [Busy::Store, Busy::Writer] {
        moves_while_busy(&mut room, busy).await;
    }
    room.close().await;
}
