//! Actual public native -> independently owned SIP -> new signed native movement.
use super::*;
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_telephone_source_returns_to_signed_native_generation_three_without_redial() {
    telephone_case(Stop::ReturnNative, true).await;
}
pub(super) async fn run(
    f: &Fixture,
    cid: &str,
    peers: &mut Vec<Peer>,
    phone: &PeerSip,
    payload: u8,
    controller: &mut CanonicalHttpClient,
    key: &str,
    route: &str,
    first: &TransitionCommand,
    first_done: &OperationRecord,
    observer: bool,
) {
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    let remote: (u64,String)=db.query_row("SELECT generation,runtime_connection_id FROM connections JOIN connection_offers ON connection_id=connections.id WHERE connections.id='codec-source'",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let original_native = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    f.server.store.revoke(&admin, &original_native).unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    let target = party_with_scope(f, &f.client.identity_id, 391, vec!["audio".into()], scope);
    let endpoint = endpoint_of(f, &target.device_id);
    let source = first_done.result.as_ref().unwrap()["connection_id"]
        .as_str()
        .unwrap();
    let command = TransitionCommand {
        operation_id: "telephone-return-native".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(source.into()),
        expected_revision: revision(f),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: "codec-source".into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let root = controller.transition(command.clone()).await.unwrap();
    let prepared = wait_prepared(f, key, &command.operation_id).await;
    let original_cutoff = decoded_readiness::original_cutoff(&prepared);
    let plan: String = db
        .query_row(
            "SELECT plan_json FROM native_replacements WHERE operation_record_id=?1",
            [&prepared.record_id],
            |r| r.get(0),
        )
        .unwrap();
    let plan: Value = serde_json::from_str(&plan).unwrap();
    assert_eq!(plan["generation"], 3);
    assert_eq!(plan["source_generation"], 2);
    let candidate = plan["candidate_connection_id"].as_str().unwrap().to_owned();
    let offer = json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":"telephone-return-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id}});
    let mut client = CanonicalClient::open(target.clone()).await.unwrap();
    let allocation = client
        .allocate_native_replacement_target(
            &command,
            &root,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await;
    if let Err(error) = &allocation {
        eprintln!(
            "telephone return allocation refused: {error:?}; current {:?}",
            status(f, key, &command.operation_id).await
        );
    }
    allocation.unwrap();
    let (request, scope) = client
        .begin_native_replacement_media(&command, &root, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    let answer = client.receive_control().await.unwrap();
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], request);
    let native_handle = handle(&answer);
    let callback = client.receive_control().await.unwrap();
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    let decoded_preparation =
        decoded_readiness::answer(&mut client, &callback, &scope, original_cutoff).await;
    let staged_until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let staged = status(f, key, &command.operation_id).await;
        if staged.effects.len() == 5
            && staged
                .effects
                .iter()
                .all(|e| e.state == EffectState::Confirmed)
        {
            break;
        }
        assert_eq!(
            staged.state,
            OperationState::Preparing,
            "telephone return private staging: {staged:?}"
        );
        assert!(
            tokio::time::Instant::now() < staged_until,
            "telephone return private staging did not settle: {staged:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(payload, 0);
    let participant = peers[1].participant.clone();
    let candidate_index = peers.len();
    peers.push(Peer {
        client,
        config: Some(target),
        identity: f.client.identity_id.clone(),
        participant: participant.clone(),
        id: candidate.clone(),
        handle: native_handle,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    });
    let (established, private) = peers.split_at_mut(candidate_index);
    let retained = &mut established[0];
    let private = &mut private[0];
    old_duplex(phone, retained, private, observer).await;
    let waiting = status(f, key, &command.operation_id).await;
    assert_eq!(
        waiting.state,
        OperationState::Preparing,
        "telephone return before signed decoder readiness: {waiting:?}"
    );
    let _frozen_decoded_ready = decoded_readiness::while_retained_audio(
        &retained.client,
        retained.handle,
        &mut retained.sequence,
        retained.clock,
        original_cutoff,
        decoded_readiness::confirm(
            private,
            decoded_preparation,
            None,
            controller,
            &command,
            &prepared,
        ),
    )
    .await;
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    let done = loop {
        let state = status(f, key, &command.operation_id).await;
        if state.state == OperationState::Completed {
            break state;
        }
        assert!(
            !matches!(
                state.state,
                OperationState::Failed | OperationState::Unknown | OperationState::Cancelled
            ),
            "telephone return stopped: {state:?}"
        );
        assert!(
            tokio::time::Instant::now() < end,
            "telephone return did not complete: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(done.result.as_ref().unwrap()["generation"], 3);
    assert_eq!(done.result.as_ref().unwrap()["participant_id"], participant);
    assert_eq!(done.result.as_ref().unwrap()["connection_id"], candidate);
    assert_eq!(done.effects.len(), 7);
    assert!(done
        .effects
        .iter()
        .all(|e| e.state == EffectState::Confirmed && e.attempt == 1));
    until(|| phone.methods.lock().unwrap().contains(&Method::Bye)).await;
    until(|| {
        db.query_row(
            "SELECT retired=1 FROM telephone_connection_lifetimes WHERE operation_record_id=?1",
            [&first_done.record_id],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    })
    .await;
    assert_eq!(remote,db.query_row("SELECT generation,runtime_connection_id FROM connections JOIN connection_offers ON connection_id=connections.id WHERE connections.id='codec-source'",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap());
    probe(
        peers,
        0,
        &[candidate_index],
        "telephone-return-retained-native-to-generation-three",
    )
    .await;
    probe(
        peers,
        candidate_index,
        if observer { &[] } else { &[0] },
        "telephone-return-generation-three-to-retained-native",
    )
    .await;
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    f.server.store.revoke(&admin, route).unwrap();
    // Late old SIP signaling/packets cannot reenter either native programme.
    phone.digit("5").await;
    phone.digit("5").await;
    phone.digit("#").await;
    tokio::join!(phone.rtp(payload), private_input_isolation(peers));
    probe(
        peers,
        0,
        &[candidate_index],
        "telephone-return-survives-old-route-revocation",
    )
    .await;
    probe(
        peers,
        candidate_index,
        if observer { &[] } else { &[0] },
        "telephone-return-current-native-owner-still-duplex",
    )
    .await;
    controller.transition(first.clone()).await.unwrap();
    controller.transition(command.clone()).await.unwrap();
    assert_eq!(
        status(f, key, &first.operation_id).await.result,
        first_done.result
    );
    assert_eq!(
        status(f, key, &command.operation_id).await.result,
        done.result
    );
    assert_eq!(
        phone.unique(),
        1,
        "return/replay redialed the old telephone route"
    );
    for peer in peers.drain(..) {
        let _ = peer.client.shutdown().await;
    }
    eprintln!(
        "actual telephone/native return passed: same logical member, retained native unchanged, generation3 actual duplex, one SIP call, exact old route absence and replay"
    );
}

// At 8 kHz these square waves are orthogonal, including at different phases.
// Distinguish a source in a mix independently of the public and private RTP SSRCs.
const RETAINED_PERIOD: usize = 4;
const PHONE_PERIOD: usize = 8;
const CANDIDATE_PERIOD: usize = 32;

fn marker_amplitude(samples: &[i32], period: usize) -> i64 {
    (0..period)
        .map(|phase| {
            samples
                .iter()
                .enumerate()
                .map(|(i, sample)| {
                    i64::from(*sample)
                        * if (i + phase) % period < period / 2 {
                            1
                        } else {
                            -1
                        }
                })
                .sum::<i64>()
                .abs()
                / samples.len() as i64
        })
        .max()
        .unwrap()
}

fn return_markers(payload: &[u8]) -> [i64; 3] {
    use super::super::super::super::super::cleanup::pcmu_marker::decode_ulaw;
    assert_eq!(payload.len(), 160, "expected negotiated 20 ms of PCMU");
    let pcm = payload.iter().copied().map(decode_ulaw).collect::<Vec<_>>();
    [RETAINED_PERIOD, PHONE_PERIOD, CANDIDATE_PERIOD].map(|period| marker_amplitude(&pcm, period))
}

#[test]
fn private_return_markers_separate_selection_and_unpublished_sources() {
    for mask in 0..8 {
        // Valid mu-law codes at approximately 0, 8, 16 and 24k amplitude.
        // Offset each source independently before mixing in the PCM domain.
        let payload = std::array::from_fn::<_, 160, _>(|i| {
            let level: i32 = [RETAINED_PERIOD, PHONE_PERIOD, CANDIDATE_PERIOD]
                .into_iter()
                .enumerate()
                .filter(|(index, _)| mask & (1 << index) != 0)
                .map(|(index, period)| {
                    if (i + index * 3) % period < period / 2 {
                        1
                    } else {
                        -1
                    }
                })
                .sum();
            let code = [0xff, 0xa0, 0x90, 0x88][level.unsigned_abs() as usize];
            if level < 0 {
                code & 0x7f
            } else {
                code
            }
        });
        for (index, amplitude) in return_markers(&payload).into_iter().enumerate() {
            if mask & (1 << index) != 0 {
                assert!(amplitude > 4000, "missed mixed source {index} in {mask}");
            } else {
                assert!(amplitude < 1000, "invented source {index} in {mask}");
            }
        }
    }
}

fn send_native_marker(peer: &mut Peer, period: usize, ssrc: u32) {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    peer.sequence = peer.sequence.wrapping_add(1);
    let packet = pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: peer.handle,
        seq: peer.sequence,
        rtp: RtpMediaPayload {
            payload: (0..160)
                .map(|i| if i % period < period / 2 { 0x80 } else { 0x00 })
                .collect::<Vec<_>>()
                .into(),
            payload_type: 0,
            sequence_number: peer.sequence as u16,
            timestamp: (peer.clock.elapsed().as_micros() * 8 / 1000) as u32,
            ssrc,
        },
    })
    .unwrap();
    peer.client.send_native_media_datagram(&packet).unwrap();
}

// The private receiver inherits precisely the old phone's selected programme.
// Its input cannot publish before the signed decoder proof and physical cut.
async fn old_duplex(phone: &PeerSip, native: &mut Peer, candidate: &mut Peer, observer: bool) {
    use rvoip_uctp::substrate::unpack_rtp_datagram;
    use std::collections::BTreeSet;
    enum Event {
        Tick,
        Native(Vec<u8>),
        Phone(Vec<u8>),
        Private(Vec<u8>),
    }
    let mut send_until = tokio::time::Instant::now() + Duration::from_secs(12);
    let mut until = send_until + Duration::from_millis(400);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut buffer = [0; 4096];
    let mut phone_at_native = BTreeSet::new();
    let mut retained_at_phone = BTreeSet::new();
    let mut retained_at_candidate = BTreeSet::new();
    while tokio::time::Instant::now() < until {
        let event = tokio::select! {
            _=tick.tick()=>Event::Tick,
            packet=native.client.receive_native_media_datagram()=>Event::Native(packet.unwrap()),
            packet=candidate.client.receive_native_media_datagram()=>Event::Private(packet.unwrap()),
            packet=phone.media.recv_from(&mut buffer)=>{let(n,_)=packet.unwrap();Event::Phone(buffer[..n].to_vec())},
        };
        match event {
            Event::Tick if tokio::time::Instant::now() < send_until => {
                send_native_marker(native, RETAINED_PERIOD, 0x4736_8000);
                send_native_marker(candidate, CANDIDATE_PERIOD, 0x4736_8002);
                phone.send_rtp_marker(0, PHONE_PERIOD).await;
            }
            Event::Native(packet) => {
                let packet = unpack_rtp_datagram(&packet).unwrap();
                assert_eq!(packet.stream_local_id, native.handle);
                assert_eq!(packet.rtp.payload_type, 0);
                let [retained, phone, private] = return_markers(&packet.rtp.payload);
                assert!(
                    retained < 1000,
                    "retained native heard its own marker: {retained}"
                );
                assert!(
                    private < 1000,
                    "retained native heard the private candidate: {private}"
                );
                if observer {
                    assert!(
                        phone < 1000,
                        "Observer telephone published its marker: {phone}"
                    );
                } else if phone > 4000 {
                    phone_at_native.insert(packet.rtp.sequence_number);
                }
            }
            Event::Phone(packet) => {
                let Some(payload) = sip_rtp_payload(&packet, 0) else {
                    continue;
                };
                let [retained, phone, private] = return_markers(payload);
                assert!(phone < 1000, "phone heard its own marker: {phone}");
                assert!(
                    private < 1000,
                    "phone heard the private candidate: {private}"
                );
                if retained > 4000 {
                    retained_at_phone.insert(u16::from_be_bytes([packet[2], packet[3]]));
                }
            }
            Event::Private(packet) => {
                let packet = unpack_rtp_datagram(&packet).unwrap();
                assert_eq!(packet.stream_local_id, candidate.handle);
                assert_eq!(packet.rtp.payload_type, 0);
                let [retained, phone, private] = return_markers(&packet.rtp.payload);
                assert!(
                    phone < 1000,
                    "private candidate heard the old phone: {phone}"
                );
                assert!(
                    private < 1000,
                    "private candidate heard its own marker: {private}"
                );
                assert!(
                    retained > 1000 || packet.rtp.payload.iter().all(|b| matches!(*b, 0xff | 0x7f)),
                    "unidentified audio in private candidate: retained={retained}, phone={phone}, private={private}"
                );
                if retained > 4000 {
                    retained_at_candidate.insert(packet.rtp.sequence_number);
                }
            }
            _ => {}
        }
        if (observer || phone_at_native.len() >= 16)
            && retained_at_phone.len() >= 16
            && retained_at_candidate.len() >= 16
            && tokio::time::Instant::now() < send_until
        {
            send_until = tokio::time::Instant::now();
            until = send_until + Duration::from_millis(400);
        }
    }
    let phone_at_native = phone_at_native.len();
    let retained_at_phone = retained_at_phone.len();
    let retained_at_candidate = retained_at_candidate.len();
    eprintln!(
        "telephone return before Ready: observer={observer} phone_to_native={phone_at_native} retained_to_phone={retained_at_phone} retained_to_candidate={retained_at_candidate} candidate_to_established=0 phone_to_candidate=0"
    );
    assert!(
        (observer || phone_at_native >= 16) && retained_at_phone >= 16 && retained_at_candidate >= 16,
        "missing selected audio before native readiness: phone_to_native={phone_at_native} retained_to_phone={retained_at_phone} retained_to_candidate={retained_at_candidate}"
    );
}
