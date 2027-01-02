//! What people can still do once one of them has moved the call to a phone:
//! send tones, consult someone in private, and take the call back.
use super::*;
use connect_client::canonical::CanonicalHttpClient;
use connect_protocol::connection_control::OfferIntent;

#[path = "telephone_beside_a_listener.rs"]
mod beside_a_listener;
#[path = "telephone_consult_moved_phone.rs"]
mod consult_moved_phone;
#[path = "telephone_left_device.rs"]
mod left_device;
#[path = "telephone_moved_hang_up.rs"]
mod moved_hang_up;
#[path = "telephone_moved_identity.rs"]
mod moved_identity;
#[path = "telephone_moved_mute.rs"]
mod moved_mute;
#[path = "telephone_moved_recovery.rs"]
mod moved_recovery;
#[path = "telephone_stale_sound.rs"]
mod stale_sound;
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

/// A person's role in the call from now on, set by somebody who may.
async fn give_role(
    reader: &CanonicalClientConfig,
    cid: &str,
    person: &str,
    operation: &str,
    role: &str,
) {
    use connect_client::session_control::{Action, Request};
    let mut client = CanonicalClient::open(reader.clone()).await.unwrap();
    let revision = session_revision(&mut client, cid).await;
    client
        .session_command(Request {
            operation_id: operation.into(),
            conversation_id: cid.into(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: Action::Role {
                participant_id: person.into(),
                role: role.into(),
            },
        })
        .await
        .unwrap();
    let _ = client.shutdown().await;
}

/// A person who accepted the call but has no media of their own yet.
struct Consulted {
    participant: String,
    config: CanonicalClientConfig,
    endpoint: String,
    client: CanonicalClient,
    /// Frames of their voice so far, each stamped with the time it was said.
    spoken: u32,
    clock: Instant,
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
        spoken: 0,
        clock: Instant::now(),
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
    if !terminal(&state_of(&current)) {
        let progress = host.server().store.signal_progress_for_test();
        let mut http = CanonicalHttpClient::open(host.http_config(&call.remote_config.credential))
            .await
            .unwrap();
        // Capture the writer generation before each authorized read. An
        // unrelated commit can wake us but cannot decide this tone's outcome.
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let before = progress.generation();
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
            if terminal(&state_of(&current)) {
                break;
            }
            tokio::time::timeout_at(until, progress.after(before))
                .await
                .map_err(|_| format!("tone {id} did not settle: {}", shown(&current)))?;
        }
    }
    if state_of(&current) == "completed" {
        Ok(())
    } else {
        Err(shown(&current))
    }
}

/// Who asks for a private consultation, and from which connection.
struct Asker<'a> {
    cid: &'a str,
    identity: &'a str,
    participant: &'a str,
    from: &'a str,
    reader: &'a CanonicalClientConfig,
}

/// `asker` asks for a consultation with the third person while `held` waits,
/// and that person connects for it. Returns the asker's client and the stream
/// of the private connection.
async fn consulted_connects(
    host: &Host,
    asker: Asker<'_>,
    person: &mut Consulted,
    held: &str,
    id: &str,
) -> Result<(CanonicalHttpClient, u16), String> {
    let (cid, reader) = (asker.cid, asker.reader);
    let store = host.server().store.clone();
    let key = host.issue(
        asker.identity,
        &[
            "session.consult",
            "session.consult.return",
            "operation.cancel",
        ],
    );
    let mut http = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    let command = TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: id.into(),
        conversation_id: cid.to_owned(),
        session_id: SESSION.into(),
        connection_id: Some(asker.from.into()),
        expected_revision: topology_revision(reader, cid).await,
        intent: TransitionIntent::Consult {
            retained_connid: held.into(),
            private_participants: vec![asker.participant.to_owned(), person.participant.clone()],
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
                conversation_id: cid.to_owned(),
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
        conversation_id: Some(cid.to_owned()),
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
    wait_completed(host, &person.config.credential, cid, &offer_id).await;
    http.transition(command.clone())
        .await
        .map_err(failed("replay"))?;
    Ok((http, handle))
}

/// The remote party consults the third person while `held` waits. Returns the
/// asker's client and the stream of the consulted person once the consultation
/// has opened.
async fn consult(
    host: &Host,
    call: &mut Call,
    person: &mut Consulted,
    held: &str,
    id: &str,
) -> Result<(CanonicalHttpClient, u16), String> {
    let asking = Asker {
        cid: &call.cid,
        identity: &host.peer.identity_id,
        participant: &call.remote_participant,
        from: REMOTE,
        reader: &call.remote_config,
    };
    let (mut http, handle) = consulted_connects(host, asking, person, held, id).await?;
    // The consultation opens once both people have been heard.
    let until = Instant::now() + Duration::from_secs(20);
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    let mut frame = 0u32;
    loop {
        tick.tick().await;
        let _ = call.remote.speak();
        person.speak(handle);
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
            return Ok((http, handle));
        }
        if terminal(&state) || Instant::now() >= until {
            return Err(shown(&current));
        }
    }
}

impl Consulted {
    /// One frame of their voice on their private connection.
    fn speak(&mut self, handle: u16) {
        self.say(handle, marked_frame());
    }
    /// One frame with these samples.
    fn say(&mut self, handle: u16, samples: Vec<u8>) {
        use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
        self.spoken += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: handle,
            seq: self.spoken,
            rtp: RtpMediaPayload {
                payload: samples.into(),
                payload_type: 0,
                sequence_number: self.spoken as u16,
                timestamp: (self.clock.elapsed().as_micros() * 8 / 1000) as u32,
                ssrc: 0x636f_6e01,
            },
        })
        .unwrap();
        let _ = self.client.send_native_media_datagram(&packet);
    }
}

enum ReturnStep {
    Confirm,
    Cancel,
    LosePhone,
    RevokeRoute,
}

/// Drive the same signed replacement up to the last point before readiness.
async fn take_back(m: &mut Moved, step: ReturnStep) -> Result<(), String> {
    let host = &m.host;
    let before = moved_hang_up::last_saved(host);
    let transfer = &mut m.transfer;
    let call = &mut m.call;
    let phone = m.phone.as_str();
    // The live phone is generation 2. Retirement fences that lifetime by
    // advancing the old connection, even when hangup prevents adoption.
    const RETIRED_PHONE_GENERATION: u64 = 3;
    let line = &m.route.phone;
    let invites = line.invites.lock().unwrap().clone();
    assert_eq!(invites.len(), 1);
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
    assert_eq!(
        connection_state(&transfer.reader, &call.cid, phone).await,
        Some(("ready".into(), 2))
    );
    let root = controller
        .http
        .transition(command.clone())
        .await
        .map_err(failed("admission"))?;
    let current = wait_preparing(controller, &command).await;
    assert_eq!(root.record_id, current.record_id);
    target
        .allocate_when_prepared(controller, &command, &current)
        .await;
    target.begin_media(&command, &current).await;

    // The candidate decodes private audio while the published phone still
    // receives the retained party. No readiness command has been sent yet.
    let (_, heard) = tokio::join!(
        target.decode_private_audio(),
        phone_hears(&mut call.remote, line)
    );
    assert!(
        heard > 30,
        "the phone lost the retained voice before confirmation"
    );
    assert!(
        hears_phone(line, &mut call.remote).await > 30,
        "the phone stopped transmitting before confirmation"
    );
    assert!(!line.received(Method::Bye));
    assert_eq!(
        state_of(&controller.status(&command).await.unwrap()),
        "preparing"
    );
    if !matches!(step, ReturnStep::Confirm) {
        let expected = match step {
            ReturnStep::Cancel => {
                controller
                    .http
                    .request_value(
                        "operation.cancel",
                        json!({"operation_id":command.operation_id}),
                        CommandScope {
                            connection_id: command.connection_id.clone(),
                            operation_id: Some("cancel-take-back".into()),
                            ..source_scope(&call.cid)
                        },
                    )
                    .await
                    .unwrap()
                    .ack()
                    .unwrap();
                "cancelled"
            }
            ReturnStep::LosePhone => {
                line.acknowledged_hang_up().await;
                "failed"
            }
            ReturnStep::RevokeRoute => {
                host.revoke(&m.route.route_token).await;
                "failed"
            }
            ReturnStep::Confirm => unreachable!(),
        };
        let done = wait_terminal(controller, &command).await;
        assert_eq!(done.record_id, root.record_id);
        assert_eq!(state_of(&done), expected, "{done:?}");
        assert!(done.result.is_none());
        if matches!(step, ReturnStep::LosePhone) {
            assert_eq!(
                done.problem.as_ref().and_then(|p| p["code"].as_str()),
                Some("refused"),
                "{}",
                shown(&done)
            );
        }
        if matches!(step, ReturnStep::RevokeRoute) {
            assert_eq!(
                done.problem.as_ref().and_then(|p| p["code"].as_str()),
                Some("credential-revoked"),
                "{}",
                shown(&done)
            );
            assert!(line.wait_for(Method::Bye, Duration::from_secs(5)).await);
            assert_eq!(*line.bye_calls.lock().unwrap(), invites);
        }
        let late = target.confirm_ready().await;
        if let Ok(record) = late {
            assert_eq!(record.record_id, done.record_id);
            assert_eq!(state_of(&record), expected);
        }
        let mut reader = CanonicalClient::open(transfer.reader.clone())
            .await
            .unwrap();
        let page = reader
            .conversation_snapshot(
                &call.cid,
                serde_json::from_value(json!({"limit":100})).unwrap(),
            )
            .await
            .unwrap();
        assert!(!page.has_more && page.next_page.is_none());
        let mut retained = false;
        let candidate = target.connection_id();
        for item in page.items {
            if let SnapshotItem::Connection(c) =
                serde_json::from_value::<SnapshotItem>(item).unwrap()
            {
                if c.session_id == SESSION {
                    if c.connection_id == candidate {
                        assert_ne!(
                            c.state, "ready",
                            "a late confirmation restored the candidate"
                        );
                    }
                    retained |=
                        c.connection_id == REMOTE && c.generation == 1 && c.state == "ready";
                }
            }
        }
        assert!(retained, "missing the unchanged retained peer");
        reader.shutdown().await.unwrap();
        if matches!(step, ReturnStep::LosePhone | ReturnStep::RevokeRoute) {
            assert_eq!(
                connection_state(&transfer.reader, &call.cid, phone).await,
                Some(("retired".into(), RETIRED_PHONE_GENERATION))
            );
        }
        if matches!(step, ReturnStep::Cancel) {
            assert_eq!(
                connection_state(&transfer.reader, &call.cid, phone).await,
                Some(("ready".into(), 2))
            );
            assert!(phone_hears(&mut call.remote, line).await > 30);
            assert!(hears_phone(line, &mut call.remote).await > 30);
            assert!(!line.received(Method::Bye));
        }
        assert_eq!(*line.invites.lock().unwrap(), invites);
        let _ = target.client.shutdown().await;
        return Ok(());
    }
    let done = {
        let deciding = async {
            target.confirm_ready().await.map_err(failed("readiness"))?;
            Ok::<_, String>(wait_terminal(controller, &command).await)
        };
        tokio::pin!(deciding);
        let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
        loop {
            tokio::select! {
                done = &mut deciding => break done?,
                _ = tick.tick() => {
                    let _ = call.remote.speak();
                    line.speak().await;
                }
            }
        }
    };
    if state_of(&done) != "completed" {
        return Err(shown(&done));
    }
    assert_eq!(done.record_id, root.record_id);
    assert!(line.wait_for(Method::Bye, Duration::from_secs(5)).await);
    let mut returned = target.party();
    for (id, state, generation) in [
        (phone, "retired", RETIRED_PHONE_GENERATION),
        (returned.connection.as_str(), "ready", 3),
        (REMOTE, "ready", 1),
    ] {
        assert_eq!(
            connection_state(&transfer.reader, &call.cid, id).await,
            Some((state.into(), generation)),
            "{id}"
        );
    }
    both_heard(&mut call.remote, &mut returned, "after return").await;
    host.revoke(&m.route.route_token).await;
    let replay = controller
        .http
        .transition(command)
        .await
        .map_err(failed("replay"))?;
    assert_eq!(replay.record_id, done.record_id);
    assert_eq!(state_of(&replay), "completed");
    assert_eq!(replay.result, done.result);
    both_heard(
        &mut call.remote,
        &mut returned,
        "after route revocation and replay",
    )
    .await;
    assert_eq!(
        *line.invites.lock().unwrap(),
        invites,
        "replay redialed the original phone"
    );
    assert_eq!(
        *line.bye_calls.lock().unwrap(),
        invites,
        "expected exactly one BYE on the original dialog"
    );
    // The phone was hung up because its person came back, not because they left.
    let left = moved_hang_up::settled(host, before, "session_participant_left").await;
    assert!(left.is_empty(), "recorded as left: {left:?}");
    let _ = returned.client.shutdown().await;
    Ok(())
}

/// A private consultation is not a prerequisite for returning to native media.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn taking_back_a_moved_phone_keeps_duplex_until_confirmation_and_does_not_redial() {
    let mut m = Moved::new().await;
    let result = take_back(&mut m, ReturnStep::Confirm).await;
    m.finish().await;
    assert_eq!(result, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn taking_back_a_moved_phone_cancel_before_confirmation_keeps_the_original_line() {
    let mut m = Moved::new().await;
    let result = take_back(&mut m, ReturnStep::Cancel).await;
    m.finish().await;
    assert_eq!(result, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn taking_back_a_moved_phone_hangup_before_confirmation_cannot_revive_the_call() {
    let mut m = Moved::new().await;
    let result = take_back(&mut m, ReturnStep::LosePhone).await;
    m.finish().await;
    assert_eq!(result, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn taking_back_a_moved_phone_route_revocation_fences_the_unconfirmed_candidate() {
    let mut m = Moved::new().await;
    let result = take_back(&mut m, ReturnStep::RevokeRoute).await;
    m.finish().await;
    assert_eq!(result, Ok(()));
}

/// The same tone and consultation while the owner is still on their device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tones_and_a_private_consultation_work_before_the_call_moves_to_a_phone() {
    let mut host = Host::start("EdDSA").await;
    let (mut call, mut person) = call_with_consultant(&mut host).await;
    assert_eq!(tone(&host, &mut call, "tone-native").await, Ok(()));
    let opened = consult(&host, &mut call, &mut person, OLD, "consult-native").await;
    assert_eq!(opened.map(drop), Ok(()));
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
        Self::with_account(Scope::operator()).await
    }
    async fn with_account(account: Scope) -> Self {
        let mut host = Host::start("EdDSA").await;
        let route = configure_phone_as(&mut host, Phone::new(true).await, account).await;
        Self::to(host, route).await
    }
    async fn to(mut host: Host, route: PhoneRoute) -> Self {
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

/// The person who stays may have chosen to hear the owner, whatever device they
/// use, instead of one named stream. That choice goes along to the phone: the
/// move completes, both hear each other, and the device from before is silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whoever_chose_to_hear_the_person_hears_them_on_the_phone_they_move_to() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "choice-reader", &[]);
    let revision = listening_revision(&reader, &call.cid, REMOTE).await;
    subscribe_to(
        &mut call.remote.client,
        &call.cid,
        REMOTE,
        "remote-chooses-the-owner",
        revision,
        &json!([{"from_participant":call.owner_participant,"kinds":["audio"]}]),
        &pcmu_capabilities(),
    )
    .await;
    both_heard(&mut call.old, &mut call.remote, "before the move").await;

    let (_transfer, _) = transfer_to_phone(&host, &call, &route, "chosen-to-phone").await;
    assert_eq!(route.phone.calls(), 1);
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    drain(&mut call.remote).await;
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    drain(&mut call.remote).await;
    assert!(!hears(&mut call.old, &mut call.remote).await, "old device");
    close(call).await;
    host.finish().await;
}

/// The name of the voice that the finished move gave to the phone.
async fn phone_voice(transfer: &mut Transfer) -> String {
    let done = poll_status(&mut transfer.controller, &transfer.command).await;
    done.result.as_ref().unwrap()["readiness"]["streams"][0]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Ask for sound that must not be given. Returns the error code, whether the
/// command was refused at once or its saved operation failed.
async fn refused_sound(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: u64,
    subscriptions: Value,
) -> String {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(revision),
    };
    let read = CommandScope {
        operation_id: None,
        expected_revision: None,
        ..scope.clone()
    };
    let mut request = client
        .send_value(
            "stream.subscribe",
            json!({"subscriptions":subscriptions}),
            scope,
        )
        .await
        .unwrap();
    let until = Instant::now() + Duration::from_secs(8);
    loop {
        let mut code = None;
        let mut last = Value::Null;
        loop {
            let frame = receive_control(client)
                .await
                .unwrap_or_else(|e| panic!("{operation}: {e:?}"));
            let payload = &frame.original()["payload"];
            assert_ne!(frame.kind(), "connection.offer", "{operation}: {payload}");
            assert_ne!(payload["state"], "completed", "{operation}: {payload}");
            code = code.or_else(|| {
                [
                    &payload["problem"]["code"],
                    &payload["code"],
                    &payload["reason"],
                ]
                .into_iter()
                .find_map(|c| c.as_str().map(|c| c.replace('_', "-")))
            });
            if frame.kind() == "operation.updated" {
                last = payload.clone();
            }
            if matches!(frame.kind(), "ack" | "error")
                && frame.original()["in_reply_to"] == request.as_str()
            {
                break;
            }
        }
        if let Some(code) = code {
            return code;
        }
        assert!(Instant::now() < until, "{operation}: no end: {last}");
        tokio::time::sleep(Duration::from_millis(200)).await;
        request = client
            .send_value(
                "operation.get",
                json!({"operation_id":operation}),
                read.clone(),
            )
            .await
            .unwrap();
    }
}

/// The person who stays on a device can still choose what they hear once the
/// other one is on a phone: the phone's voice by its name, the person behind
/// it, silence, and the voice again. Every choice is proven by packets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_person_who_stayed_can_choose_and_silence_a_phone_somebody_moved_to() {
    let mut m = Moved::new().await;
    let voice = phone_voice(&mut m.transfer).await;
    let (cid, reader) = (m.call.cid.clone(), m.transfer.reader.clone());
    let owner = m.call.owner_participant.clone();
    let named = json!([{"strm_id":voice}]);
    let remote = &mut m.call.remote;
    for (operation, command, payload, heard) in [
        (
            "by-name",
            "stream.subscribe",
            json!({"subscriptions":named}),
            true,
        ),
        (
            "by-person",
            "stream.subscribe",
            json!({"subscriptions":[{"from_participant":owner,"kinds":["audio"]}]}),
            true,
        ),
        // A named stop also beats the choice of the person that was kept.
        (
            "stop",
            "stream.unsubscribe",
            json!({"strm_ids":[voice]}),
            false,
        ),
        (
            "again",
            "stream.subscribe",
            json!({"subscriptions":named}),
            true,
        ),
    ] {
        let revision = listening_revision(&reader, &cid, REMOTE).await;
        select_streams(
            &mut remote.client,
            &cid,
            REMOTE,
            operation,
            revision,
            (command, payload),
            &pcmu_capabilities(),
        )
        .await;
        drain(remote).await;
        let packets = hears_phone(&m.route.phone, remote).await;
        assert_eq!(packets > 30, heard, "{operation}: {packets} packets");
        assert!(heard || packets == 0, "{operation}: {packets} packets");
        // What this person says is not part of the choice.
        assert!(
            phone_hears(remote, &m.route.phone).await > 30,
            "{operation}"
        );
    }
    drain(remote).await;
    assert!(!hears(&mut m.call.old, remote).await, "old device");
    m.finish().await;
}

/// The choice ends with the line: neither a phone that hung up nor one whose
/// route account was withdrawn can be chosen, and neither is heard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_that_is_no_longer_entitled_to_the_call_cannot_be_chosen() {
    for case in ["hung up", "route revoked"] {
        let mut m = Moved::new().await;
        let voice = phone_voice(&mut m.transfer).await;
        let (cid, reader) = (m.call.cid.clone(), m.transfer.reader.clone());
        if case == "hung up" {
            m.route.phone.hang_up().await;
            wait_connection(&reader, &cid, &m.phone, "retired", Duration::from_secs(5)).await;
        } else {
            m.host.revoke(&m.route.route_token).await;
        }
        let revision = listening_revision(&reader, &cid, REMOTE).await;
        let remote = &mut m.call.remote;
        let named = json!([{"strm_id":voice}]);
        let code = refused_sound(
            &mut remote.client,
            &cid,
            REMOTE,
            "too-late",
            revision,
            named,
        )
        .await;
        observe(&format!("choice after: {case}"), &code);
        // A withdrawn route ends its line a moment later. Until then the
        // phone may not be chosen, afterwards it is not there.
        assert!(
            matches!(code.as_str(), "not-found" | "forbidden"),
            "{case}: {code}"
        );
        drain(remote).await;
        assert_eq!(hears_phone(&m.route.phone, remote).await, 0, "{case}");
        m.finish().await;
    }
}

/// Somebody who joins with a device after the move has no sound path to the
/// phone. They are told that this cannot be done, not that they may not do it.
/// Somebody without the right to choose sound is still told that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn somebody_who_joins_beside_a_moved_phone_is_told_that_they_cannot_hear_it() {
    let mut m = Moved::new().await;
    let voice = phone_voice(&mut m.transfer).await;
    let (cid, reader) = (m.call.cid.clone(), m.transfer.reader.clone());
    let consulted = m.person.config.identity_id.clone();
    let (muted, _) = m.host.device(&consulted, "listens-to-nobody", &[]);
    let owner = m.call.owner_participant.clone();
    let by_person = json!([{"from_participant":owner,"kinds":["audio"]}]);
    for (name, config, expected) in [
        ("late", m.person.config.clone(), "incompatible-capabilities"),
        ("late-without-the-right", muted, "forbidden"),
    ] {
        let mut client = CanonicalClient::open(config.clone()).await.unwrap();
        let offer = format!("{name}-offer");
        let handle = join_audio(&mut client, &cid, &offer, name, &format!("{name}-voice")).await;
        wait_completed(&m.host, &config.credential, &cid, &offer).await;
        let mut late = Party::new(client, name, handle, 0x6c61_7465);
        for (how, wanted) in [
            ("name", json!([{"strm_id":voice}])),
            ("person", by_person.clone()),
        ] {
            let revision = listening_revision(&reader, &cid, name).await;
            let operation = format!("{name}-by-{how}");
            let code =
                refused_sound(&mut late.client, &cid, name, &operation, revision, wanted).await;
            assert_eq!(code, expected, "{operation}");
        }
        drain(&mut late).await;
        assert_eq!(hears_phone(&m.route.phone, &mut late).await, 0, "{name}");
        let _ = late.client.shutdown().await;
    }
    drain(&mut m.call.remote).await;
    assert!(hears_phone(&m.route.phone, &mut m.call.remote).await > 30);
    m.finish().await;
}

/// During a private talk the person who stayed cannot choose the phone of the
/// one outside it. Afterwards they can. No command opens such a talk beside a
/// moved phone today, so this one is registered by the server's test support.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_cannot_be_chosen_out_of_a_private_talk() {
    let mut m = Moved::new().await;
    let voice = phone_voice(&mut m.transfer).await;
    let (cid, reader) = (m.call.cid.clone(), m.transfer.reader.clone());
    let owner = m.call.owner_participant.clone();
    let mut client = CanonicalClient::open(m.person.config.clone())
        .await
        .unwrap();
    join_audio(&mut client, &cid, "confidant-offer", CONSULTED, "confidant").await;
    wait_completed(
        &m.host,
        &m.person.config.credential,
        &cid,
        "confidant-offer",
    )
    .await;
    let named = json!([{"strm_id":voice}]);
    let by_person = json!([{"from_participant":owner,"kinds":["audio"]}]);
    let talk = m
        .host
        .server()
        .service
        .private_talk_for_test([REMOTE, CONSULTED])
        .unwrap();
    let remote = &mut m.call.remote;
    for (operation, wanted) in [("private-name", &named), ("private-person", &by_person)] {
        let revision = listening_revision(&reader, &cid, REMOTE).await;
        let wanted = wanted.clone();
        let code = refused_sound(
            &mut remote.client,
            &cid,
            REMOTE,
            operation,
            revision,
            wanted,
        )
        .await;
        assert_eq!(code, "forbidden", "{operation}");
    }
    drop(talk);
    let revision = listening_revision(&reader, &cid, REMOTE).await;
    let can = pcmu_capabilities();
    subscribe_to(
        &mut remote.client,
        &cid,
        REMOTE,
        "public",
        revision,
        &named,
        &can,
    )
    .await;
    drain(remote).await;
    assert!(hears_phone(&m.route.phone, remote).await > 30);
    let _ = client.shutdown().await;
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

/// A key pressed in the moment the server takes a phone in is answered
/// `authority-busy` before anything is done with it, and the sender sends it
/// again (docs/developer/native-dtmf-journal.md). This sends the same tone
/// again while that is the answer, a bounded number of times. The phone gets
/// nothing meanwhile, and any other answer is the result.
async fn tone_past_busy(
    host: &Host,
    call: &mut Call,
    id: &str,
    phone: &Phone,
) -> Result<(), String> {
    const TRIES: usize = 10;
    for attempt in 1..=TRIES {
        let answer = tone(host, call, id).await;
        assert!(
            !phone.received(Method::Info),
            "try {attempt}: the phone got a tone"
        );
        match answer {
            Err(busy) if busy.starts_with("send: ") && busy.contains("\"authority-busy\"") => {
                println!("tone try {attempt} of {TRIES} answered busy");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            answer => {
                println!("tone answered at try {attempt} of {TRIES}");
                return answer;
            }
        }
    }
    Err(format!("busy at each of {TRIES} tries"))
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
    let early = tone_past_busy(&host, &mut call, "tone-early", &route.phone).await;
    assert_eq!(early, Ok(()));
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

/// Being taken out of the call is not the same as hanging up. The owner may not
/// join again on any device, and the person who stayed hears neither the phone
/// nor the device from before the move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn someone_taken_out_while_on_the_phone_cannot_join_again() {
    let mut moved = Moved::new().await;
    let cid = moved.call.cid.clone();
    let owner = &moved.host.owner.identity_id;
    let (config, _) = moved.host.device(owner, "came-back", &["stream.subscribe"]);
    let mut back = CanonicalClient::open(config).await.unwrap();
    remove_owner(&moved.host, &moved.call).await;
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

async fn received_tone(client: &mut CanonicalClient) -> Envelope {
    loop {
        let frame = receive_control(client).await.unwrap();
        if frame.kind() == "dtmf.received" {
            return frame;
        }
    }
}

/// A tone keyed on the phone arrives at the other person as `dtmf.received`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tones_keyed_on_the_phone_reach_the_other_person_after_the_move() {
    let mut m = Moved::new().await;
    m.route.phone.acknowledged_digit("7").await;
    let received = tokio::time::timeout(
        Duration::from_secs(5),
        received_tone(&mut m.call.remote.client),
    )
    .await
    .expect("no dtmf.received");
    let wire = received.original();
    assert_eq!(wire["cid"], m.call.cid);
    assert_eq!(wire["sid"], SESSION);
    assert_eq!(wire["connid"], REMOTE);
    assert!(wire["operation_id"].as_str().unwrap().starts_with("dtmfr_"));
    assert_eq!(wire["payload"]["source"], "sip-info");
    assert_eq!(wire["payload"]["digits"], "7");
    assert_eq!(wire["payload"]["duration_ms"], 160);
    m.finish().await;
}

/// The first INFO after the public success needs no time for the phone
/// listener to catch up. No snapshot read, media probe or retry in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_tone_after_move_success_reaches_the_other_person() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let (mut call, mut person) = call_with_consultant(&mut host).await;
    let mut transfer = start_transfer(&host, &call, &route, "first-tone").await;
    let phone = &route.phone;
    tokio::time::timeout(Duration::from_secs(10), phone.answered.notified())
        .await
        .expect("the server did not call the phone");
    let confirming = async {
        let mut frames = tokio::time::interval(Duration::from_millis(20));
        let mut frame = 0usize;
        loop {
            frames.tick().await;
            phone.speak().await;
            frame += 1;
            if matches!(frame, 50 | 55 | 60) {
                phone.digit(CONFIRMATION[(frame - 50) / 5]).await;
            }
        }
    };
    let done = tokio::select! {
        biased;
        done = wait_terminal(&mut transfer.controller, &transfer.command) => done,
        _ = confirming => unreachable!(),
    };
    assert_eq!(state_of(&done), "completed");
    phone.acknowledged_digit("8").await;
    let received = tokio::time::timeout(
        Duration::from_secs(5),
        received_tone(&mut call.remote.client),
    )
    .await
    .expect("first post-move tone was lost");
    let wire = received.original();
    assert_eq!(wire["cid"], call.cid);
    assert_eq!(wire["sid"], SESSION);
    assert_eq!(wire["connid"], REMOTE);
    assert_eq!(wire["payload"]["source"], "sip-info");
    assert_eq!(wire["payload"]["digits"], "8");
    let _ = person.client.shutdown().await;
    close(call).await;
    host.finish().await;
}

/// Permission to receive tones and carry duplex audio grants no permission
/// to send a tone from that telephone. Leave the real SIP dialog connected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_phone_without_send_permission_cannot_publish_a_tone() {
    let mut account = Scope::collaboration(vec!["*".into()]);
    account.operations.extend([
        "admin".into(),
        "stream.subscribe".into(),
        "dtmf.receive".into(),
    ]);
    assert!(!account
        .operations
        .iter()
        .any(|op| op == "dtmf.send" || op == "*"));
    let mut m = Moved::with_account(account).await;
    let scope = CommandScope {
        conversation_id: Some(m.call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some("receive-only".into()),
        expected_revision: None,
    };
    m.call
        .remote
        .client
        .send_native_dtmf(scope, "5", 100, "info")
        .await
        .unwrap();
    assert!(
        m.route
            .phone
            .wait_for(Method::Info, Duration::from_secs(2))
            .await
    );
    m.route.phone.acknowledged_digit("7").await;
    // The final read expires and retires this test peer.
    assert!(tokio::time::timeout(
        Duration::from_secs(2),
        received_tone(&mut m.call.remote.client)
    )
    .await
    .is_err());
    m.finish().await;
}

/// The other person can also consult someone while the phone waits, and the
/// owner can take the call back onto a device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
            .map(drop)
        } else {
            take_back(&mut m, ReturnStep::Confirm).await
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
