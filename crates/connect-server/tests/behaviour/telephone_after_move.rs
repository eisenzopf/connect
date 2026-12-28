//! What people can still do once one of them has moved the call to a phone:
//! send tones, consult someone in private, and take the call back.
use super::*;
use connect_client::canonical::CanonicalHttpClient;
use connect_protocol::connection_control::OfferIntent;

#[path = "telephone_two_receivers.rs"]
mod two_receivers;

const CONSULTED: &str = "consulted-device";
const TONES: &[&str] = &["dtmf.send", "dtmf.receive"];

fn failed(step: &str) -> impl Fn(connect_client::ClientError) -> String + '_ {
    move |error| format!("{step}: {error:?}")
}

fn shown(update: &OperationUpdated) -> String {
    serde_json::to_value(update).unwrap().to_string()
}

/// A person who accepted the call but has no media of their own yet.
struct Consulted {
    participant: String,
    config: CanonicalClientConfig,
    endpoint: String,
    client: CanonicalClient,
}

/// A call whose people may use tones, with a third person available to consult.
async fn call_with_consultant(host: &mut Host) -> (Call, Consulted) {
    let may = [
        &["stream.subscribe", "stream.unsubscribe", "connection.end"],
        TONES,
    ]
    .concat();
    host.owner = host.device(&host.owner.identity_id, "tones", &may).0;
    let identity = host
        .server()
        .store
        .create_identity("behaviour-consulted")
        .unwrap()
        .id;
    let sender_may = [TONES, &["operation.cancel"]].concat();
    let mut call = negotiate_call_for(host, &[], &sender_may).await;
    activate_call(&mut call).await;
    let participant = join_without_media(host, &mut call, &identity).await;
    let (config, endpoint) = host.device(
        &identity,
        "consulted",
        &["stream.subscribe", "dtmf.receive", "connection.end"],
    );
    let client = CanonicalClient::open(config.clone()).await.unwrap();
    let person = Consulted {
        participant,
        config,
        endpoint,
        client,
    };
    (call, person)
}

/// The owner adds a person to the running call, and they accept.
async fn join_without_media(host: &Host, call: &mut Call, identity: &str) -> String {
    use connect_client::session_control::{Action, Request};
    let room = call
        .old
        .client
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|room| room.id == call.cid)
        .unwrap();
    let added = call
        .old
        .client
        .participant_change(
            &call.cid,
            "add-consulted",
            Some(room.revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity,"kind":"human","role":"consultant"}),
            ),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!("not added: {added:?}")
    };
    let request = |operation: &str, revision, action| Request {
        operation_id: operation.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    };
    let media = json!({"audio":["g.711-mu"]});
    let revision = topology_revision(&call.remote_config, &call.cid).await;
    call.old
        .client
        .session_command(request(
            "invite-consulted",
            revision,
            Action::Invite {
                participants: vec![participant.participant_id.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: media.clone(),
            },
        ))
        .await
        .unwrap();
    let revision = topology_revision(&call.remote_config, &call.cid).await;
    let key = host.issue(identity, &[]);
    CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap()
        .session_command(request(
            "accept-consulted",
            revision,
            Action::Accept {
                capabilities: media,
            },
        ))
        .await
        .unwrap();
    participant.participant_id
}

/// The remote party keys one tone. Ok once the server says it was submitted.
async fn tone(host: &Host, call: &mut Call, id: &str) -> Result<(), String> {
    let scope = CommandScope {
        conversation_id: Some(call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some(id.into()),
        expected_revision: None,
    };
    let mut current = call
        .remote
        .client
        .send_native_dtmf(scope.clone(), "5", 100, "info")
        .await
        .map_err(failed("send"))?;
    let mut http = CanonicalHttpClient::open(host.http_config(&call.remote_config.credential))
        .await
        .unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    while !terminal(&state_of(&current)) && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(50)).await;
        current = http
            .operation_get(
                id,
                CommandScope {
                    operation_id: None,
                    ..scope.clone()
                },
            )
            .await
            .map_err(failed("status"))?;
    }
    if state_of(&current) == "completed" {
        Ok(())
    } else {
        Err(shown(&current))
    }
}

/// The remote party consults the third person while `held` waits. Ok once the
/// consultation has opened.
async fn consult(
    host: &Host,
    call: &mut Call,
    person: &mut Consulted,
    held: &str,
    id: &str,
) -> Result<(), String> {
    let store = host.server().store.clone();
    let key = host.issue(
        &host.peer.identity_id,
        &["session.consult", "operation.cancel"],
    );
    let mut http = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    let command = TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: id.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(REMOTE.into()),
        expected_revision: topology_revision(&call.remote_config, &call.cid).await,
        intent: TransitionIntent::Consult {
            retained_connid: held.into(),
            private_participants: vec![call.remote_participant.clone(), person.participant.clone()],
            hold_treatment: HoldTreatment::Silence,
        },
    };
    let refused = |step: &str, error: connect_protocol::Error| {
        format!("{step}: {} {}", error.code, error.message)
    };
    http.transition(command.clone())
        .await
        .map_err(failed("admission"))?;
    let origin = store
        .native_consultation_origin(&key.id, command.clone())
        .map_err(|error| refused("origin", error))?;
    let offer_id = format!("{id}-offer");
    let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()},
        "streams_offered":[{"id":"private-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    store
        .register_native_consultation_leg(
            &origin,
            OfferIntent {
                operation_id: offer_id.clone(),
                conversation_id: call.cid.clone(),
                session_id: SESSION.into(),
                connection_id: CONSULTED.into(),
                by_participant: None,
                expected_revision: Some(0),
                offer: offer.clone(),
            },
            &person.endpoint,
        )
        .map_err(|error| refused("private leg", error))?;
    let scope = CommandScope {
        conversation_id: Some(call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(CONSULTED.into()),
        operation_id: Some(offer_id.clone()),
        expected_revision: Some(0),
    };
    person
        .client
        .send_value("connection.offer", offer, scope.clone())
        .await
        .map_err(failed("offer"))?;
    let answer = receive_control(&mut person.client)
        .await
        .map_err(failed("answer"))?;
    if answer.kind() != "connection.answer" {
        return Err(format!("answer: {}", answer.original()));
    }
    let handle = answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let callback = receive_control(&mut person.client)
        .await
        .map_err(failed("parameters"))?;
    let reply = mirrored_answer(&callback, &pcmu_capabilities());
    person
        .client
        .answer_connection_offer(&callback, serde_json::from_value(reply).unwrap(), &scope)
        .await
        .map_err(failed("parameter answer"))?;
    wait_completed(host, &person.config.credential, &call.cid, &offer_id).await;
    http.transition(command.clone())
        .await
        .map_err(failed("replay"))?;
    // The consultation opens once both people have been heard.
    let mut voice = PrivateVoice::new(&person.client, handle);
    let until = Instant::now() + Duration::from_secs(20);
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    let mut frame = 0u32;
    loop {
        tick.tick().await;
        let _ = call.remote.speak();
        voice.speak();
        frame += 1;
        if !frame.is_multiple_of(10) {
            continue;
        }
        let current = http
            .operation_get(
                id,
                CommandScope {
                    connection_id: Some(REMOTE.into()),
                    ..source_scope(&call.cid)
                },
            )
            .await
            .map_err(failed("status"))?;
        let state = state_of(&current);
        if state == "completed" {
            return Ok(());
        }
        if terminal(&state) || Instant::now() >= until {
            return Err(shown(&current));
        }
    }
}

/// The consulted person's voice on their private connection.
struct PrivateVoice<'a> {
    client: &'a CanonicalClient,
    handle: u16,
    sequence: u32,
}
impl<'a> PrivateVoice<'a> {
    fn new(client: &'a CanonicalClient, handle: u16) -> Self {
        Self {
            client,
            handle,
            sequence: 0,
        }
    }
    fn speak(&mut self) {
        use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
        self.sequence += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: self.handle,
            seq: self.sequence,
            rtp: RtpMediaPayload {
                payload: marked_frame().into(),
                payload_type: 0,
                sequence_number: self.sequence as u16,
                timestamp: self.sequence * 160,
                ssrc: 0x636f_6e01,
            },
        })
        .unwrap();
        let _ = self.client.send_native_media_datagram(&packet);
    }
}

/// The owner takes the call from `phone` onto a new device.
async fn take_back(
    host: &Host,
    transfer: &mut Transfer,
    call: &mut Call,
    phone: &str,
) -> Result<(), String> {
    let (config, endpoint) = host.device(
        &host.owner.identity_id,
        "taking-back",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&transfer.reader, &call.cid).await;
    let command = TransitionCommand {
        connection_id: Some(phone.into()),
        ..replace_command("take-back", &call.cid, revision, &endpoint)
    };
    let mut target = Target::open(&config).await;
    let controller = &mut transfer.controller;
    let mut current = controller
        .http
        .transition(command.clone())
        .await
        .map_err(failed("admission"))?;
    let until = Instant::now() + Duration::from_secs(10);
    while state_of(&current) == "accepted" && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(50)).await;
        current = controller
            .status(&command)
            .await
            .map_err(failed("status"))?;
    }
    if state_of(&current) != "preparing" {
        return Err(shown(&current));
    }
    target
        .allocate(&command, &current)
        .await
        .map_err(failed("allocation"))?;
    target.begin_media(&command, &current).await;
    let deciding = async {
        target.decode_private_audio().await;
        target.confirm_ready().await.map_err(failed("readiness"))?;
        Ok::<_, String>(wait_terminal(controller, &command).await)
    };
    tokio::pin!(deciding);
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    let done = loop {
        tokio::select! {
            done = &mut deciding => break done?,
            _ = tick.tick() => { let _ = call.remote.speak(); }
        }
    };
    if state_of(&done) == "completed" {
        Ok(())
    } else {
        Err(shown(&done))
    }
}

/// The same tone and consultation while the owner is still on their device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tones_and_a_private_consultation_work_before_the_call_moves_to_a_phone() {
    let mut host = Host::start("EdDSA").await;
    let (mut call, mut person) = call_with_consultant(&mut host).await;
    assert_eq!(tone(&host, &mut call, "tone-native").await, Ok(()));
    assert_eq!(
        consult(&host, &mut call, &mut person, OLD, "consult-native").await,
        Ok(())
    );
    let _ = person.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// A call the owner has moved to their phone, with both people heard.
struct Moved {
    call: Call,
    person: Consulted,
    transfer: Transfer,
    phone: String,
    route: PhoneRoute,
    host: Host,
}
impl Moved {
    async fn new() -> Self {
        let mut host = Host::start("EdDSA").await;
        let route = configure_phone(&mut host, Phone::new(true).await).await;
        let (mut call, person) = call_with_consultant(&mut host).await;
        let (transfer, phone) = transfer_to_phone(&host, &call, &route, "to-phone").await;
        assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
        assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
        Self {
            call,
            person,
            transfer,
            phone,
            route,
            host,
        }
    }
    async fn finish(self) {
        let _ = self.person.client.shutdown().await;
        close(self.call).await;
        self.host.finish().await;
    }
}

/// The server sent the phone no tone, also not a little later.
async fn no_tone(phone: &Phone, case: &str) {
    assert!(
        !phone.wait_for(Method::Info, Duration::from_secs(1)).await,
        "{case}: the phone got a tone"
    );
}

/// Once the owner has moved the call to their phone, the other person can
/// still key tones to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tones_reach_the_phone_after_the_call_moved_to_it() {
    let mut m = Moved::new().await;
    assert!(!m.route.phone.received(Method::Info));
    assert_eq!(tone(&m.host, &mut m.call, "tone-phone").await, Ok(()));
    assert!(
        m.route
            .phone
            .wait_for(Method::Info, Duration::from_secs(2))
            .await,
        "the phone got no tone"
    );
    m.finish().await;
}

/// Beside a phone that somebody moved to, the other person cannot change
/// device. They are told no more than for a line that does not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_changes_device_beside_a_phone_that_somebody_moved_to() {
    let mut m = Moved::new().await;
    let identity = m.host.peer.identity_id.clone();
    let (_, endpoint) = m
        .host
        .device(&identity, "beside-the-phone", &["stream.subscribe"]);
    let key = m.host.issue(&identity, &["connection.replace"]);
    let mut http = CanonicalHttpClient::open(m.host.http_config(&key.token))
        .await
        .unwrap();
    for (operation, line) in [
        ("beside-nobody", "no-such-line"),
        ("beside-the-phone", m.phone.as_str()),
    ] {
        let revision = topology_revision(&m.transfer.reader, &m.call.cid).await;
        let mut command = replace_command(operation, &m.call.cid, revision, &endpoint);
        command.connection_id = Some(REMOTE.into());
        command.intent = TransitionIntent::Replace {
            endpoint_id: Some(endpoint.clone()),
            candidate_connid: None,
            retained_connid: line.into(),
            video: None,
        };
        match http.transition(command).await {
            Err(connect_client::ClientError::Application(problem)) => {
                assert_eq!(problem.code, "forbidden", "{operation}: {problem:?}")
            }
            other => panic!("{operation} is refused: {:?}", other.map(|u| state_of(&u))),
        }
    }
    assert!(phone_hears(&mut m.call.remote, &m.route.phone).await > 30);
    assert!(hears_phone(&m.route.phone, &mut m.call.remote).await > 30);
    assert_eq!(m.route.phone.calls(), 1);
    m.finish().await;
}

/// The server recorded the tone but never learned that it did. It must say
/// that the outcome is unknown, and not that it was only busy. The same
/// operation never sends the tone, and a restarted server still has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tone_of_unknown_outcome_is_not_reported_as_busy_and_is_never_sent_later() {
    let mut m = Moved::new().await;
    let store = &m.host.server().store;
    store.lose_next_signal_receipt_for_test().unwrap();
    for attempt in ["first", "repeated"] {
        let refused = tone(&m.host, &mut m.call, "tone-lost").await.unwrap_err();
        observe(attempt, &refused);
        assert!(refused.contains("storage-unavailable"), "{refused}");
    }
    no_tone(&m.route.phone, "unknown outcome").await;

    m.host.restart().await;
    let mut http = CanonicalHttpClient::open(m.host.http_config(&m.call.remote_config.credential))
        .await
        .unwrap();
    let scope = CommandScope {
        conversation_id: Some(m.call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        ..Default::default()
    };
    let original = http.operation_get("tone-lost", scope).await.unwrap();
    observe("after the restart", shown(&original));
    assert!(shown(&original).contains("tone-lost"));
    assert_ne!(state_of(&original), "completed");
    no_tone(&m.route.phone, "restarted").await;
    m.finish().await;
}

/// While the phone has been answered but the move is not confirmed, the
/// owner's device is still their place in the call and gets the tone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tone_goes_to_the_old_device_and_not_to_a_phone_still_being_added() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, person) = call_with_consultant(&mut host).await;
    let transfer = start_transfer(&host, &call, &route, "unconfirmed").await;
    route.phone.wait_for_call(Duration::from_secs(5)).await;
    assert_eq!(tone(&host, &mut call, "tone-early").await, Ok(()));
    no_tone(&route.phone, "not yet published").await;
    drop(transfer);
    let _ = person.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// A phone that hung up, lost its route's account, or whose owner was removed
/// from the conversation gets no tone, and the sender is told it was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_tone_reaches_a_phone_that_is_no_longer_entitled_to_the_call() {
    for case in ["hung up", "route revoked", "member removed"] {
        let mut m = Moved::new().await;
        match case {
            "hung up" => m.route.phone.hang_up().await,
            "route revoked" => m.host.revoke(&m.route.route_token).await,
            _ => remove_owner(&m.host, &m.call).await,
        }
        if case == "hung up" {
            wait_connection(
                &m.transfer.reader,
                &m.call.cid,
                &m.phone,
                "retired",
                Duration::from_secs(5),
            )
            .await;
        }
        let result = tone(&m.host, &mut m.call, "tone-late").await;
        observe(&format!("tone after: {case}"), format!("{result:?}"));
        assert!(result.is_err(), "{case}: {result:?}");
        no_tone(&m.route.phone, case).await;
        m.finish().await;
    }
}

/// The owner hangs up the phone and joins again in the browser. They and the
/// person who stayed hear each other as before the move, and so does a third
/// person who came in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn someone_who_hung_up_the_phone_joins_again_and_everyone_hears_everyone() {
    let Moved {
        mut call,
        person,
        transfer,
        phone,
        route,
        host,
    } = Moved::new().await;
    let (cid, reader) = (call.cid.clone(), transfer.reader);
    route.phone.hang_up().await;
    let gone = wait_connection(&reader, &cid, &phone, "retired", Duration::from_secs(5)).await;
    assert_eq!(gone.map(|(state, _)| state).as_deref(), Some("retired"));

    let mut client = person.client;
    let handle = join_audio(&mut client, &cid, "third-offer", CONSULTED, "third-voice").await;
    wait_completed(&host, &person.config.credential, &cid, "third-offer").await;
    let mut third = Party::new(client, CONSULTED, handle, 0x7468_6972);
    let remote = &mut call.remote;
    hear_each_other(
        &reader,
        &cid,
        (&mut third, "third-voice"),
        (remote, "remote-voice"),
    )
    .await;
    both_heard(&mut third, remote, "after the phone").await;

    let mut back = come_back(&host, &cid).await;
    for (person, voice) in [(&mut *remote, "remote-voice"), (&mut third, "third-voice")] {
        hear_each_other(&reader, &cid, (&mut back, "back-voice"), (person, voice)).await;
    }
    both_heard(&mut back, remote, "back again").await;
    both_heard(&mut back, &mut third, "back again").await;
    both_heard(&mut third, remote, "all three").await;
    // What the ended phone still sends reaches nobody, nor does the device
    // from before the move.
    drain(remote).await;
    assert_eq!(hears_phone(&route.phone, remote).await, 0, "ended phone");
    drain(remote).await;
    assert!(!hears(&mut call.old, remote).await, "old device");
    for party in [back, third] {
        let _ = party.client.shutdown().await;
    }
    close(call).await;
    host.finish().await;
}

/// What the journal has saved since `floor`, as text.
fn saved_since(host: &Host, floor: i64) -> Vec<(i64, String)> {
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
    let db = rusqlite::Connection::open_with_flags(&host.config.database, flags).unwrap();
    let mut facts = db
        .prepare("SELECT seq, body FROM durable_journal_facts WHERE seq>?1 ORDER BY seq")
        .unwrap();
    let rows = facts
        .query_map([floor], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
        })
        .unwrap();
    rows.map(|row| {
        let (seq, body) = row.unwrap();
        (seq, String::from_utf8_lossy(&body).into_owned())
    })
    .collect()
}

/// The saved facts of one kind since `floor`, once `enough` of them are there
/// or the time is over.
async fn saved_of(
    host: &Host,
    floor: i64,
    kind: &str,
    enough: usize,
    within: Duration,
) -> Vec<String> {
    let kind = format!("\"kind\":\"{kind}\"");
    let until = Instant::now() + within;
    loop {
        let found: Vec<_> = saved_since(host, floor)
            .into_iter()
            .filter_map(|(_, body)| body.contains(&kind).then_some(body))
            .collect();
        if found.len() >= enough || Instant::now() >= until {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The owner's phone hangs up while the other person stays. That the owner
/// left is saved at once, with its cause, and only once. The other person
/// stays in a call that goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_that_hangs_up_is_recorded_as_left_while_the_call_goes_on() {
    let moved = Moved::new().await;
    let floor = saved_since(&moved.host, 0).last().map_or(0, |fact| fact.0);
    moved.route.phone.hang_up().await;
    let within = Duration::from_secs(5);
    let left = saved_of(&moved.host, floor, "session_participant_left", 1, within).await;
    observe("left after the phone hung up", format!("{}", left.len()));
    assert_eq!(left.len(), 1, "saved that the owner left: {left:?}");
    assert!(left[0].contains("disconnected"), "the cause: {}", left[0]);
    // Nothing more follows, and the call has not ended.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let later = Duration::ZERO;
    let left = saved_of(&moved.host, floor, "session_participant_left", 2, later).await;
    assert_eq!(left.len(), 1, "saved twice: {left:?}");
    let ended = saved_of(&moved.host, floor, "session_ended", 1, later).await;
    assert!(ended.is_empty(), "the call ended: {ended:?}");
    moved.finish().await;
}

/// The other person leaves first, then the owner's phone hangs up. Nobody is
/// connected any more, so the call ends when the time to come back is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_ends_after_the_moved_phone_is_the_last_to_hang_up() {
    let mut moved = Moved::new().await;
    let floor = saved_since(&moved.host, 0).last().map_or(0, |fact| fact.0);
    let _ = moved.call.remote.client.shutdown().await;
    let within = Duration::from_secs(10);
    let left = saved_of(&moved.host, floor, "session_participant_left", 1, within).await;
    assert_eq!(left.len(), 1, "the other person left: {left:?}");
    moved.route.phone.hang_up().await;
    let hung_up = Instant::now();
    // The time to come back is 30 seconds here.
    let within = Duration::from_secs(45);
    let ended = saved_of(&moved.host, floor, "session_ended", 1, within).await;
    observe(
        "ended after the last hang-up",
        format!("{:?}", hung_up.elapsed()),
    );
    assert_eq!(ended.len(), 1, "the call never ended");
    assert!(ended[0].contains("reconnect-grace-expired"), "{}", ended[0]);
    assert!(
        hung_up.elapsed() > Duration::from_secs(20),
        "ended too early"
    );
    let left = saved_of(
        &moved.host,
        floor,
        "session_participant_left",
        2,
        Duration::ZERO,
    )
    .await;
    assert_eq!(left.len(), 2, "both left: {left:?}");
    let _ = moved.person.client.shutdown().await;
    let _ = moved.call.old.client.shutdown().await;
    moved.host.finish().await;
}

/// Being taken out of the call is not the same as hanging up. The server hangs
/// up the owner's phone. The owner may not join again on any device, and the
/// person who stayed hears neither the phone nor the device from before the move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn someone_taken_out_while_on_the_phone_cannot_join_again() {
    let mut moved = Moved::new().await;
    let cid = moved.call.cid.clone();
    let owner = &moved.host.owner.identity_id;
    let (config, _) = moved.host.device(owner, "came-back", &["stream.subscribe"]);
    let mut back = CanonicalClient::open(config).await.unwrap();
    remove_owner(&moved.host, &moved.call).await;
    // Their phone is hung up. It does not stay on a call that it has no part in.
    let hung_up = moved
        .route
        .phone
        .wait_for(Method::Bye, Duration::from_secs(5));
    assert!(hung_up.await, "the phone of somebody who was taken out");
    for name in ["came-back", moved.phone.clone().as_str()] {
        let joined = offer_audio(&mut back, &cid, &format!("back-{name}"), name).await;
        assert!(joined.is_err(), "joined again as {name}: {joined:?}");
        let remote = &mut moved.call.remote;
        drain(remote).await;
        let heard = hears_phone(&moved.route.phone, remote).await;
        assert_eq!(heard, 0, "the phone of somebody who was taken out");
        drain(remote).await;
        assert!(!hears(&mut moved.call.old, remote).await, "old device");
    }
    let _ = back.shutdown().await;
    moved.finish().await;
}

async fn both_heard(one: &mut Party, other: &mut Party, when: &str) {
    drain(other).await;
    assert!(
        hears(one, other).await,
        "{when}: {} is silent",
        one.connection
    );
    drain(one).await;
    assert!(
        hears(other, one).await,
        "{when}: {} is silent",
        other.connection
    );
}

/// The owner leaves the conversation altogether.
async fn remove_owner(host: &Host, call: &Call) {
    removal_of_the_owner(host, call).await
}
fn removal_of_the_owner(host: &Host, call: &Call) -> impl std::future::Future<Output = ()> {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let server = host.server();
    let admin = server
        .store
        .issue(
            &host.owner.identity_id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap()
        .id;
    let before = server.store.membership_snapshot(&admin, &call.cid).unwrap();
    let participant_id = before
        .participants
        .iter()
        .find(|p| p.identity_id == host.owner.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let service = server.service.clone();
    let request = MembershipRequest {
        operation_id: "remove-owner".into(),
        conversation_id: call.cid.clone(),
        expected_revision: before.revision,
        change: MembershipAction::Remove {
            participant_id,
            reason: None,
        },
    };
    async move {
        service.execute_membership(admin, request).await.unwrap();
    }
}

/// A tone keyed on the phone arrives at the other person as `dtmf.received`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "contract: a tone keyed on a moved phone reaches the other person; today no dtmf.received arrives"]
async fn tones_keyed_on_the_phone_reach_the_other_person_after_the_move() {
    let mut m = Moved::new().await;
    m.route.phone.digit("7").await;
    let received = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = receive_control(&mut m.call.remote.client).await.unwrap();
            if frame.kind() == "dtmf.received" {
                break frame.original()["payload"]["digits"].clone();
            }
        }
    })
    .await;
    observe("tone keyed on the phone", format!("{received:?}"));
    assert_eq!(received.expect("no dtmf.received"), json!("7"));
    m.finish().await;
}

/// The other person can also consult someone while the phone waits, and the
/// owner can take the call back onto a device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "contract: a moved phone waits during a private consultation and gives the call back; today forbidden and forbidden"]
async fn a_private_consultation_and_taking_the_call_back_work_after_it_moved_to_a_phone() {
    let mut results = Vec::new();
    for case in ["consultation", "taking back"] {
        let mut m = Moved::new().await;
        let result = if case == "consultation" {
            consult(
                &m.host,
                &mut m.call,
                &mut m.person,
                &m.phone,
                "consult-phone",
            )
            .await
        } else {
            take_back(&m.host, &mut m.transfer, &mut m.call, &m.phone).await
        };
        observe(&format!("{case} after the move"), format!("{result:?}"));
        results.push((case, result));
        m.finish().await;
    }
    assert!(results.iter().all(|(_, r)| r.is_ok()), "{results:#?}");
}

/// Core has already moved the audio, but the move is not recorded yet. Until
/// it is, the phone is not a place in the call and gets no tone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tone_keyed_while_the_move_is_being_recorded_does_not_go_to_the_phone() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, person) = call_with_consultant(&mut host).await;
    let id = "recording";
    let pause = host
        .server()
        .service
        .pause_canonical_sip_cut_for_test(id)
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, id).await;
    let confirmed = async {
        route.phone.answered.notified().await;
        let mut media = tokio::time::interval(AUDIO_FRAME_PERIOD);
        let mut frame = 0;
        loop {
            media.tick().await;
            route.phone.speak().await;
            frame += 1;
            let slot = frame % 50;
            if frame >= 50 && matches!(slot, 0 | 5 | 10) {
                route.phone.digit(CONFIRMATION[slot / 5]).await;
            }
        }
    };
    tokio::select! {
        _ = pause.entered() => {}
        _ = confirmed => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(20)) => panic!("the audio never moved"),
    }
    let result = tone(&host, &mut call, "tone-moved").await;
    observe("tone before the Session knows", format!("{result:?}"));
    assert!(result.is_err(), "{result:?}");

    // Another writer holds the database, so the finished move waits for its
    // record. The tone is keyed then, and recorded right after the move.
    let writer = rusqlite::Connection::open(&host.config.database).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    pause.release();
    let recorded = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let state = state_of(&transfer.controller.status(&transfer.command).await.unwrap());
        writer.execute_batch("ROLLBACK").unwrap();
        state
    };
    let keyed = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        tone(&host, &mut call, "tone-unrecorded").await
    };
    let (state, result) = tokio::join!(recorded, keyed);
    observe("tone before the record", format!("{state}: {result:?}"));
    assert_eq!(state, "committing");
    assert!(result.is_err(), "{result:?}");
    no_tone(&route.phone, "the move was not recorded").await;

    let done = wait_terminal(&mut transfer.controller, &transfer.command).await;
    assert_eq!(state_of(&done), "completed");
    assert_eq!(tone(&host, &mut call, "tone-recorded").await, Ok(()));
    assert!(
        route
            .phone
            .wait_for(Method::Info, Duration::from_secs(2))
            .await
    );
    assert_eq!(route.phone.count(Method::Info), 1);
    let _ = person.client.shutdown().await;
    close(call).await;
    host.finish().await;
}
