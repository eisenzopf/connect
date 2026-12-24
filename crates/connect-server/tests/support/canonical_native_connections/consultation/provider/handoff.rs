//! A caller goes from the person to the AI that the person consulted. The AI
//! takes the call on a separate public connection. Nothing of the private part
//! may reach the caller, that connection or the AI's earlier public one, and
//! the private AI may not hear the call.
use super::*;
use connect_client::canonical::PreparedHandoffNativeAudio;
use connect_protocol::transitions::{OperationState, OutgoingDisposition, RoleScope};
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Party {
    Caller,
    Person,
    Ai,
    EarlierAi,
}
const PARTIES: [Party; 4] = [Party::Caller, Party::Person, Party::Ai, Party::EarlierAi];

struct Room<'a> {
    clients: &'a mut [CanonicalClient],
    ai: PreparedHandoffNativeAudio,
    earlier: &'a mut CanonicalClient,
    handles: [u16; 2],
    clocks: [tokio::time::Instant; 2],
    sequence: u32,
}
impl Room<'_> {
    fn speak(&mut self, party: Party, audio: &[u8]) {
        let index = match party {
            Party::Caller => 0,
            Party::Person => 1,
            Party::Ai => return self.ai.send_pcmu(audio).unwrap(),
            Party::EarlierAi => unreachable!(),
        };
        self.sequence += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: self.handles[index],
            seq: self.sequence,
            rtp: RtpMediaPayload {
                payload: audio.to_vec().into(),
                payload_type: 0,
                sequence_number: self.sequence as u16,
                timestamp: (self.clocks[index].elapsed().as_micros() * 8 / 1000) as u32,
                ssrc: 0x4736_0001,
            },
        })
        .unwrap();
        self.clients[index]
            .send_native_media_datagram(&packet)
            .unwrap();
    }
    /// One party speaks for two seconds, or nobody does. Everyone in `hears`
    /// must hear something and nobody in `silent` may hear anything. The
    /// private AI speaks to the person all the time.
    async fn probe(&mut self, speaker: Option<Party>, hears: &[Party], silent: &[Party]) {
        let begun = tokio::time::Instant::now();
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let marked = (0..160)
            .map(|i| if i % 16 < 8 { 0x80 } else { 0x00 })
            .collect::<Vec<u8>>();
        let mut heard = [0usize; 4];
        while begun.elapsed() < Duration::from_millis(2300) {
            let (caller, person) = self.clients.split_at_mut(1);
            let payload =
                |bytes: Vec<u8>| unpack_rtp_datagram(&bytes).unwrap().rtp.payload.to_vec();
            let (receiver, audio) = tokio::select! {
                _ = tick.tick() => {
                    if let Some(speaker) = speaker {
                        if begun.elapsed() < Duration::from_secs(2) {
                            self.speak(speaker, &marked);
                        }
                    }
                    continue;
                }
                packet = caller[0].receive_native_media_datagram() => (0, payload(packet.unwrap().to_vec())),
                packet = person[0].receive_native_media_datagram() => (1, payload(packet.unwrap().to_vec())),
                audio = self.ai.receive_pcmu() => (2, audio.unwrap().to_vec()),
                packet = self.earlier.receive_native_media_datagram() => (3, payload(packet.unwrap().to_vec())),
            };
            if audio.iter().any(|b| !matches!(*b, 0xff | 0x7f)) {
                heard[receiver] += 1;
            }
        }
        println!("handoff audio: speaker={speaker:?} heard={heard:?}");
        for (party, frames) in PARTIES.iter().zip(heard) {
            assert!(
                !silent.contains(party) || frames == 0,
                "{party:?} heard {frames} frames while {speaker:?} spoke"
            );
            assert!(
                !hears.contains(party) || frames > 10,
                "{party:?} heard only {frames} frames of {speaker:?}"
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn case(
    f: &Fixture,
    clients: &mut [CanonicalClient],
    earlier: &mut CanonicalClient,
    ai_identity: &str,
    consult: &TransitionCommand,
    consultation: &str,
    provider: &Provider,
    bridge: &Bridge,
    handles: [u16; 2],
    clocks: [tokio::time::Instant; 2],
) {
    use Party::*;
    let cid = consult.conversation_id.clone();
    let grant = || {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.extend([
            "stream.subscribe".into(),
            "stream.unsubscribe".into(),
            "session.handoff".into(),
            "operation.cancel".into(),
        ]);
        scope
    };
    let TransitionIntent::Consult {
        private_participants,
        ..
    } = &consult.intent
    else {
        unreachable!()
    };
    let [person_id, ai_id] = private_participants.as_slice() else {
        unreachable!()
    };
    let incoming = "ai-takes-the-call";
    let config = party_with_scope(f, ai_identity, 103, vec!["audio".into()], grant());
    let ai = CanonicalClient::open(config).await.unwrap();
    let ai = ai
        .prepare_handoff_native_audio(
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some(consult.session_id.clone()),
                connection_id: Some(incoming.into()),
                operation_id: Some("prepare-ai-to-take-the-call".into()),
                expected_revision: Some(0),
            },
            json!({"substrate":"quic",
                "capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},
                "streams_offered":[{"id":"ai-public-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],
                "handoff_preparation":{"profile":"connect-handoff-preparation-v1"}}),
        )
        .await
        .unwrap();
    let policy = ai.policy_record_id().to_owned();
    let mut room = Room {
        clients,
        ai,
        earlier,
        handles,
        clocks,
        sequence: 130_000,
    };
    // The private part stays private while the AI's public connection waits.
    let others = [Caller, Ai, EarlierAi];
    room.probe(Some(Person), &[Person], &others).await;
    let private_input = provider.private_audio.load(Ordering::SeqCst);
    room.probe(Some(Caller), &[Person], &others).await;
    assert_eq!(
        provider.private_audio.load(Ordering::SeqCst),
        private_input,
        "the private AI heard the caller"
    );
    room.probe(Some(Ai), &[Person], &others).await;

    let person = f.server.store.authenticate(&f.client.credential).unwrap();
    let key = f
        .server
        .store
        .issue(
            &person.identity_id,
            grant(),
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let handoff = |operation: &str, candidate: &str| TransitionCommand {
        operation_id: operation.into(),
        conversation_id: cid.clone(),
        session_id: consult.session_id.clone(),
        connection_id: Some("codec-target".into()),
        expected_revision: session_now(f).topology_revision,
        intent: TransitionIntent::Handoff {
            source_participant: person_id.clone(),
            target_participant: ai_id.clone(),
            retained_connid: "codec-source".into(),
            candidate_connid: Some(candidate.into()),
            outgoing: OutgoingDisposition::Observe,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: std::collections::BTreeMap::from([
            ("policy_ref".into(), json!(policy)),
            ("consultation_record_id".into(), json!(consultation)),
        ]),
    };
    // The private connection itself can never become the public speaker.
    let private = handoff("private-ai-speaks", &format!("pvc_{consultation}"));
    controller.transition(private.clone()).await.unwrap();
    let refused = observe_control(
        f,
        &key.id,
        &private.operation_id,
        ControlNeed::State(OperationState::Failed),
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        refused.problem,
        Some(json!({"code":"forbidden","source":"native-handoff"}))
    );
    assert!(refused.effects.is_empty());
    let command = handoff("caller-to-ai", incoming);
    controller.transition(command.clone()).await.unwrap();
    let done = observe_control(
        f,
        &key.id,
        &command.operation_id,
        ControlNeed::Completed,
        Duration::from_secs(15),
    )
    .await;
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["retained_connection_ids"], json!(["codec-source"]));
    assert_eq!(result["admitted_connection_ids"], json!([incoming]));
    assert_eq!(done.effects.len(), 1);
    assert_eq!(done.effects[0].attempt, 1);
    assert_eq!(
        controller.transition(command).await.unwrap().result,
        done.result
    );

    // The caller and the AI speak with each other. The person listens.
    let private_input = provider.private_audio.load(Ordering::SeqCst);
    room.probe(Some(Caller), &[Ai, Person], &[Caller, EarlierAi])
        .await;
    room.probe(Some(Ai), &[Caller, Person], &[Ai, EarlierAi])
        .await;
    assert_eq!(
        provider.private_audio.load(Ordering::SeqCst),
        private_input,
        "the private AI heard the call"
    );
    room.probe(Some(Person), &[], &others).await;
    room.probe(None, &[], &others).await;
    let history = room.clients[0]
        .history(&cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(!serde_json::to_string(&history.messages)
        .unwrap()
        .contains("private provider transcript marker"));
    // The consultation is over, so the private AI was sent away once.
    assert!(matches!(bridge.status(), PrivateVapiStatus::Stopped { .. }));
    assert_eq!(provider.ended.load(Ordering::SeqCst), 1);
    let _ = room.ai.shutdown().await;
}
