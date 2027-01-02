//! Two actual disjoint private audiences, using public signed native clients.
use super::*;
use connect_protocol::transitions::{
    EffectState, OperationAction, OperationRecord, OperationState,
};
use futures_util::future::select_all;

const RA: usize = 0;
const PA: usize = 1;
const CA: usize = 2;
const PB: usize = 3;
const RB: usize = 4;
const CB: usize = 5;
fn audio_probe_ssrc(index: usize) -> u32 {
    0x4736_8000 + u32::try_from(index).expect("fixture media source")
}

struct Peer {
    client: CanonicalClient,
    config: Option<CanonicalClientConfig>,
    identity: String,
    participant: String,
    id: String,
    handle: u16,
    clock: tokio::time::Instant,
    sequence: u32,
    live: bool,
}
struct Group {
    command: TransitionCommand,
    key: connect_store::IssuedCredential,
    record: String,
    primary: usize,
    remote: usize,
    candidate: usize,
}
fn revision(f: &Fixture) -> u64 {
    session_now(f).topology_revision
}
/// Where the live Session has a consultation. `None` once it is over.
#[cfg(feature = "test-support")]
fn live_state(f: &Fixture, record: &str) -> Option<&'static str> {
    f.server
        .service
        .live_consultation_for_test("native-session", record)
        .unwrap()
        .map(|(at, _)| at)
}
fn stream_revision(f: &Fixture, id: &str) -> u64 {
    connection_stream_revision(f, id)
}
fn capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
fn handle(answer: &Envelope) -> u16 {
    answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}
async fn enroll(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
) -> Peer {
    enroll_scoped(f, owner, cid, name, index, public_media, false).await
}
async fn enroll_scoped(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
    handoff: bool,
) -> Peer {
    enroll_kind(
        f,
        owner,
        cid,
        name,
        index,
        public_media,
        handoff,
        IdentityKind::Human,
    )
    .await
}
async fn enroll_kind(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
    handoff: bool,
    kind: IdentityKind,
) -> Peer {
    enroll_kind_with_scope(
        f,
        owner,
        cid,
        name,
        index,
        public_media,
        handoff,
        kind,
        None,
    )
    .await
}
async fn enroll_kind_with_scope(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
    handoff: bool,
    kind: IdentityKind,
    scope: Option<Scope>,
) -> Peer {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let ProvisioningOutcome::Identity {
        identity_id: identity,
        ..
    } = f
        .server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Identity {
                operation_id: format!("identity-{name}"),
                alias: name.into(),
                kind: kind.clone(),
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let config = if let Some(scope) = scope {
        party_with_scope(f, &identity, index, vec!["audio".into()], scope)
    } else if handoff {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.extend([
            "stream.subscribe".into(),
            "stream.unsubscribe".into(),
            "session.handoff".into(),
        ]);
        party_with_scope(f, &identity, index, vec!["audio".into()], scope)
    } else {
        party_with_capabilities(f, &identity, index, true, vec!["audio".into()])
    };
    admit(
        f,
        owner,
        cid,
        name,
        index,
        public_media,
        kind,
        identity,
        config,
    )
    .await
}
/// Add an existing identity to the conversation and its call.
async fn admit(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
    kind: IdentityKind,
    identity: String,
    config: CanonicalClientConfig,
) -> Peer {
    let room = owner
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let added = owner
        .participant_change(
            cid,
            &format!("add-{name}"),
            Some(room.revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity,"kind":kind,"role":"consultant"}),
            ),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!()
    };
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    // Existing invitations preserve their original Session intent/capabilities.
    // Initial SIP fixtures use "call" and a narrower codec set than the older
    // all-native conference fixture; enrollment must not renegotiate either.
    let session = session_now(f);
    let medium = match session.media.iter().any(|kind| kind == "video") {
        true => "voice+video",
        false => "voice",
    };
    let intent = session.intent.expect("invited Session has an intent");
    let invitation_capabilities = session
        .capabilities_offer
        .expect("invited Session has an offer");
    // Correlate both signed deliveries with this invitation before further
    // commands can read a pending acceptance as their own control response.
    use sha2::{Digest, Sha256};
    let invitation = Request {
        operation_id: format!("invite-{name}"),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: Some(revision(f)),
        action: Action::Invite {
            participants: vec![participant.participant_id.clone()],
            medium: medium.into(),
            intent,
            capabilities: invitation_capabilities.clone(),
        },
    };
    // One bounded exchange. Neither a queued invitation on a different
    // endpoint nor a previous participant's reply can extend its deadline.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let sent = tokio::time::timeout_at(until, signed_invite(owner, &invitation))
        .await
        .unwrap_or_else(|_| panic!("missing signed invitation receipt for {name}"));
    let incoming = tokio::time::timeout_at(until, client.receive_session_invitation())
        .await
        .unwrap_or_else(|_| panic!("missing directed invitation for {name}"))
        .unwrap();
    let wire = incoming.original();
    assert_eq!(wire["cid"], cid);
    assert_eq!(wire["sid"], invitation.session_id);
    let digest = Sha256::digest(sent.record.as_bytes());
    assert_eq!(
        wire["operation_id"],
        format!("sinv_{}", hex::encode(&digest[..16]))
    );
    assert_eq!(wire["payload"]["to"], json!([participant.participant_id]));
    assert_eq!(
        wire["payload"]["capabilities_offer"],
        invitation_capabilities
    );
    tokio::time::timeout_at(
        until,
        client.session_command(Request {
            operation_id: format!("accept-{name}"),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(f)),
            action: Action::Accept {
                capabilities: invitation_capabilities.clone(),
            },
        }),
    )
    .await
    .unwrap_or_else(|_| panic!("missing acceptance receipt for {name}"))
    .unwrap();
    tokio::time::timeout_at(
        until,
        acceptance_relay(
            owner,
            &invitation,
            &participant.participant_id,
            &invitation_capabilities,
            vec![sent.request],
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("missing acceptance relay for {name}"));
    let h = if public_media {
        offer_public_audio(f, &mut client, cid, name, &config.credential).await
    } else {
        0
    };
    Peer {
        client,
        config: Some(config),
        identity,
        participant: participant.participant_id,
        // Keep private physical IDs distinct from public Participant aliases,
        // so snapshot assertions detect references rather than matching names.
        id: if public_media {
            name.into()
        } else {
            format!("closed-physical-{index}")
        },
        handle: h,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    }
}
async fn offer_public_audio(
    f: &Fixture,
    client: &mut CanonicalClient,
    cid: &str,
    name: &str,
    credential: &str,
) -> u16 {
    let op = format!("offer-{name}");
    let answer = negotiate_media(client, cid, &op, name,
            json!([{"id":format!("{name}-voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]),capabilities()).await;
    wait_native_operation(f, credential, cid, &op).await;
    handle(&answer)
}
async fn select(f: &Fixture, peers: &mut [Peer], cid: &str, target: usize, source: usize) {
    let source = peers[source].participant.clone();
    let id = peers[target].id.clone();
    stream_control(
        &mut peers[target].client,
        cid,
        &id,
        &format!("select-{id}"),
        stream_revision(f, &id),
        "stream.subscribe",
        json!({"subscriptions":[{"from_participant":source,"kinds":["audio"]}]}),
    )
    .await;
}
#[path = "groups/operation_watch.rs"]
pub(super) mod operation_watch;
use operation_watch::{status, wait_state};

// A running call continues real authenticated input while its independent
// controller awaits metadata. Silence cannot satisfy any marked-audio probe.
async fn with_live_media<F: std::future::Future>(
    peers: &mut [Peer],
    may_retire: Option<usize>,
    work: F,
) -> F::Output {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    tokio::pin!(work);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {biased;
            result=&mut work=>return result,
            _=tick.tick()=>{
                for (index,peer) in peers.iter_mut().enumerate().filter(|(_,p)|p.live && p.handle!=0) {
                    peer.sequence+=1;
                    let packet=pack_rtp_datagram(&RtpDatagram {flags:0,stream_local_id:peer.handle,seq:peer.sequence,rtp:RtpMediaPayload {payload:vec![0xff;160].into(),payload_type:0,sequence_number:peer.sequence as u16,timestamp:(peer.clock.elapsed().as_micros()*8/1000)as u32,ssrc:audio_probe_ssrc(index)}}).unwrap();
                    if let Err(error)=peer.client.send_native_media_datagram(&packet) {
                        if may_retire==Some(index) {peer.live=false;}else{panic!("live media input failed before transition completion: {error:?}");}
                    }
                }
            }
        }
    }
}
/// Read what reached each device during a long silence. The first silent
/// frame after a talk still fades its last sound out, within a millisecond.
/// Left unread, that frame would be charged to whoever talks next.
async fn read_silence(peers: &mut [Peer]) {
    use rvoip_uctp::substrate::unpack_rtp_datagram;
    for peer in peers.iter_mut().filter(|p| p.live && p.handle != 0) {
        let mut loud = 0;
        let quiet = Duration::from_millis(100);
        while let Ok(bytes) =
            tokio::time::timeout(quiet, peer.client.receive_native_media_datagram()).await
        {
            let bytes = bytes.unwrap();
            let packet = unpack_rtp_datagram(&bytes).unwrap();
            assert_eq!(packet.stream_local_id, peer.handle);
            let samples = packet.rtp.payload.iter();
            loud += samples.filter(|b| !matches!(**b, 0xff | 0x7f)).count();
        }
        assert!(loud <= 8, "{} heard {loud} samples in a silence", peer.id);
    }
}
async fn begin(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary: usize,
    remote: usize,
    candidate: usize,
) -> Group {
    let retained = peers[remote].id.clone();
    let (command, key, record) =
        begin_request(f, peers, cid, name, primary, &retained, candidate).await;
    Group {
        command,
        key,
        record,
        primary,
        remote,
        candidate,
    }
}
async fn begin_request(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary: usize,
    retained: &str,
    candidate: usize,
) -> (TransitionCommand, connect_store::IssuedCredential, String) {
    let identity = peers[primary].identity.clone();
    let participant = peers[primary].participant.clone();
    let connection = peers[primary].id.clone();
    begin_connection_request(
        f,
        peers,
        cid,
        name,
        &identity,
        &participant,
        &connection,
        retained,
        candidate,
    )
    .await
}
async fn begin_connection_request(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary_identity: &str,
    primary_participant: &str,
    primary_connection: &str,
    retained: &str,
    candidate: usize,
) -> (TransitionCommand, connect_store::IssuedCredential, String) {
    let asked = send_connection_request(
        f,
        peers,
        cid,
        name,
        primary_identity,
        primary_participant,
        primary_connection,
        retained,
        candidate,
    )
    .await;
    wait_state(f, &asked.1.id, name, false).await;
    asked
}
/// Everything that asking in private takes, up to the server's decision.
#[allow(clippy::too_many_arguments)]
async fn send_connection_request(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary_identity: &str,
    primary_participant: &str,
    primary_connection: &str,
    retained: &str,
    candidate: usize,
) -> (TransitionCommand, connect_store::IssuedCredential, String) {
    let mut ready = prepare_connection_request(
        f,
        peers,
        cid,
        name,
        primary_identity,
        primary_participant,
        primary_connection,
        retained,
        candidate,
    )
    .await;
    ready
        .controller
        .transition(ready.command.clone())
        .await
        .unwrap();
    (ready.command, ready.key, ready.record)
}
/// The consultant's own leg is up. Sending the command once more starts it.
struct Ready {
    controller: CanonicalHttpClient,
    command: TransitionCommand,
    key: connect_store::IssuedCredential,
    record: String,
}
async fn prepare_connection_request(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary_identity: &str,
    primary_participant: &str,
    primary_connection: &str,
    retained: &str,
    candidate: usize,
) -> Ready {
    let mut grant = Scope::collaboration(vec!["*".into()]);
    grant.operations.extend([
        "session.consult".into(),
        "session.consult.return".into(),
        "operation.cancel".into(),
    ]);
    let key = f
        .server
        .store
        .issue(
            primary_identity,
            grant,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let command = TransitionCommand {
        operation_id: name.into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(primary_connection.into()),
        expected_revision: revision(f),
        intent: TransitionIntent::Consult {
            retained_connid: retained.into(),
            private_participants: vec![
                primary_participant.into(),
                peers[candidate].participant.clone(),
            ],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    controller.transition(command.clone()).await.unwrap();
    let origin = f
        .server
        .store
        .native_consultation_origin(&key.id, command.clone())
        .unwrap();
    let cfg = peers[candidate].config.as_ref().unwrap().clone();
    let id = peers[candidate].id.clone();
    let op = format!("offer-{id}");
    let offer = json!({"substrate":"quic","capabilities":capabilities(),
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()},
        "streams_offered":[{"id":format!("{id}-voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    let endpoint = endpoint_of(f, &cfg.device_id);
    // Trusted invitation registration; actual allocation/confirmation below is
    // signed by the independent current native peer, through the public SDK.
    f.server
        .store
        .register_native_consultation_leg(
            &origin,
            connect_protocol::connection_control::OfferIntent {
                operation_id: op.clone(),
                conversation_id: cid.into(),
                session_id: "native-session".into(),
                connection_id: id.clone(),
                by_participant: None,
                expected_revision: Some(0),
                offer: offer.clone(),
            },
            &endpoint,
        )
        .unwrap();
    let answer = negotiate_media_payload(&mut peers[candidate].client, cid, &op, &id, offer).await;
    wait_native_operation(f, &cfg.credential, cid, &op).await;
    peers[candidate].handle = handle(&answer);
    Ready {
        controller,
        command,
        key,
        record: origin.record_id().into(),
    }
}
async fn restore(f: &Fixture, peers: &mut [Peer], cid: &str, group: &Group) {
    let mut cfg = canonical_http_config(f);
    cfg.credential = group.key.token.clone();
    let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
    let command = TransitionCommand {
        operation_id: format!("return-{}", group.command.operation_id),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(peers[group.primary].id.clone()),
        expected_revision: revision(f),
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: group.record.clone(),
            retained_connid: peers[group.remote].id.clone(),
        },
        payload_extensions: Default::default(),
    };
    controller.transition(command.clone()).await.unwrap();
    let done = wait_state(f, &group.key.id, &command.operation_id, true).await;
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["remote_continuing"], true);
    assert_eq!(
        result["retired_connection_ids"],
        json!([peers[group.candidate].id])
    );
    assert_eq!(done.effects.len(), 1);
    assert_eq!(done.effects[0].attempt, 1);
    let replay = controller.transition(command).await.unwrap();
    assert_eq!(replay.result, done.result);
    peers[group.candidate].live = false;
}

// One marked source at a time. Every live receiver is sampled, with strict
// zero non-silent frames outside the expected audience and >10 at its partner.
// The final quiet interval drains only the same authorized source's tail.
fn audio_probe_category(name: &str) -> &'static str {
    match name {
        "replace-real-preparation-retains-remote-audio" => "replacement-preparation-remote",
        "replace-real-preparation-retains-source-role" => "replacement-preparation-source",
        "replace-before-prepare-remote" => "replacement-baseline-remote",
        "replace-before-prepare-source" => "replacement-baseline-source",
        "replace-moved-remote-reaches-only-target" => "replacement-first-committed-remote",
        "replace-moved-survives-old-source-and-controller-revoke" => {
            "replacement-old-authority-revoked-remote"
        }
        _ if name.starts_with("replace-") => "replacement",
        _ if name.contains("private") => "consultation",
        _ => "other",
    }
}
/// Samples in one 20 ms frame, and in each of its seven number marks.
const FRAME: usize = 160;
const MARK: usize = 16;
/// Loud audio that carries the number of its frame, so a receiver can tell
/// which frames are missing. The marks survive the server's resampling.
fn numbered_frame(number: usize) -> Vec<u8> {
    let loud = |high: bool| if high { 0x80 } else { 0x00 };
    (0..FRAME)
        .map(|at| match at / MARK {
            bit if bit < 7 => loud(number >> bit & 1 == 1),
            _ => loud(at % MARK < MARK / 2),
        })
        .collect()
}
fn frame_number(payload: &[u8]) -> usize {
    (0..7)
        .filter(|bit| payload[MARK * bit + MARK / 2] >= 0x80)
        .fold(0, |number, bit| number | 1 << bit)
}
struct NativeProbeSequence {
    receiver: usize,
    /// Its place in the talk, counted by the sender from zero.
    number: usize,
    arrived: tokio::time::Instant,
    handle: u16,
    sequence: u32,
    decoded_samples: usize,
    non_silent: bool,
}
async fn probe(peers: &mut [Peer], source: usize, allowed: &[usize], name: &str) {
    let _ = probe_sequences(peers, source, allowed, name, false).await;
}
async fn probe_sequences(
    peers: &mut [Peer],
    source: usize,
    allowed: &[usize],
    name: &str,
    capture: bool,
) -> Vec<NativeProbeSequence> {
    probe_sequences_with_video(peers, source, allowed, name, capture, None).await
}
async fn probe_sequences_with_video(
    peers: &mut [Peer],
    source: usize,
    allowed: &[usize],
    name: &str,
    capture: bool,
    video: Option<(usize, &mut replacement::decoded_readiness::VideoTail)>,
) -> Vec<NativeProbeSequence> {
    observe_audio(peers, source, allowed, name, capture, video, 11).await
}
/// Talk for two seconds and require at least `minimum` marked frames at each
/// allowed receiver. Pass zero to judge the returned frames yourself.
async fn observe_audio(
    peers: &mut [Peer],
    source: usize,
    allowed: &[usize],
    name: &str,
    capture: bool,
    mut video: Option<(usize, &mut replacement::decoded_readiness::VideoTail)>,
    minimum: usize,
) -> Vec<NativeProbeSequence> {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    enum Event {
        Tick,
        Quiet,
        Packet(
            usize,
            std::result::Result<Vec<u8>, connect_client::ClientError>,
        ),
    }
    let send_until = tokio::time::Instant::now() + Duration::from_secs(2);
    let minimum_tail = send_until + Duration::from_millis(300);
    let until = send_until + Duration::from_secs(2);
    let quiet = Duration::from_millis(200);
    let mut last_marked = tokio::time::Instant::now();
    let mut quiesced = false;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut original_sequences = Vec::new();
    let mut counts = vec![0usize; peers.len()];
    let mut received_packets = vec![0usize; peers.len()];
    let mut sent_packets = 0usize;
    let mut previous_timestamp = None;
    let mut timestamp_steps: Option<(u32, u32)> = None;
    while tokio::time::Instant::now() < until {
        let event = {
            let receives = peers
                .iter_mut()
                .enumerate()
                .filter(|(_, p)| p.live && p.handle != 0)
                .map(|(i, p)| {
                    Box::pin(async move { (i, p.client.receive_native_media_datagram().await) })
                })
                .collect::<Vec<_>>();
            // A fixed tail can leave authorized audio from this source queued
            // for the next probe, where it would be attributed to another source.
            // Keep enforcing this source's original audience until measured quiet.
            if tokio::time::Instant::now() >= minimum_tail && last_marked.elapsed() >= quiet {
                tokio::select! {biased;
                    ((i,packet),_,_)=select_all(receives)=>Event::Packet(i,packet),
                    _=tokio::time::sleep(Duration::from_millis(1))=>Event::Quiet,
                }
            } else {
                tokio::select! {
                    _=tick.tick()=>Event::Tick,
                    ((i,packet),_,_)=select_all(receives)=>Event::Packet(i,packet),
                }
            }
        };
        match event {
            Event::Quiet => {
                quiesced = true;
                break;
            }
            Event::Tick if tokio::time::Instant::now() < send_until => {
                let p = &mut peers[source];
                p.sequence += 1;
                let packet = pack_rtp_datagram(&RtpDatagram {
                    flags: 0,
                    stream_local_id: p.handle,
                    seq: p.sequence,
                    rtp: RtpMediaPayload {
                        payload: numbered_frame(sent_packets).into(),
                        payload_type: 0,
                        sequence_number: p.sequence as u16,
                        timestamp: {
                            // A device counts samples, so its stamps are whole
                            // frames apart. A new talk moves on to the time
                            // that passed in silence.
                            let timestamp = previous_timestamp.map_or_else(
                                || (p.clock.elapsed().as_millis() / 20) as u32 * FRAME as u32,
                                |last: u32| last.wrapping_add(FRAME as u32),
                            );
                            if let Some(previous) = previous_timestamp {
                                let step = timestamp.wrapping_sub(previous);
                                timestamp_steps = Some(match timestamp_steps {
                                    Some((minimum, maximum)) => {
                                        (minimum.min(step), maximum.max(step))
                                    }
                                    None => (step, step),
                                });
                            }
                            previous_timestamp = Some(timestamp);
                            timestamp
                        },
                        ssrc: audio_probe_ssrc(source),
                    },
                })
                .unwrap();
                p.client.send_native_media_datagram(&packet).unwrap();
                sent_packets += 1;
            }
            Event::Packet(i, bytes) => {
                let bytes = bytes.unwrap();
                let packet = unpack_rtp_datagram(&bytes).unwrap();
                if packet.stream_local_id != peers[i].handle {
                    let (receiver, tail) = video
                        .as_mut()
                        .expect("unnegotiated non-audio stream in audio probe");
                    assert_eq!(i, *receiver, "video reached a different physical reader");
                    assert!(
                        tail.packets() + original_sequences.len() < 2048,
                        "bounded combined audio/video observation"
                    );
                    tail.observe(&bytes)
                        .expect("video must match the original negotiated reader and source");
                    continue;
                }
                assert_eq!(packet.stream_local_id, peers[i].handle);
                received_packets[i] += 1;
                if capture {
                    assert_eq!(packet.rtp.payload_type, 0);
                    assert_eq!(packet.rtp.payload.len(), 160);
                    // Actual stateless G.711 mu-law expansion. This observation
                    // is never used as readiness or a whole-window quality pass.
                    let pcm = packet
                        .rtp
                        .payload
                        .iter()
                        .map(|byte| {
                            let v = !*byte;
                            let value = (((i32::from(v & 15) << 3) + 132)
                                << (i32::from(v & 112) >> 4))
                                - 132;
                            if v & 128 != 0 {
                                -value
                            } else {
                                value
                            }
                        })
                        .collect::<Vec<_>>();
                    assert!(original_sequences.len() < 2048);
                    original_sequences.push(NativeProbeSequence {
                        receiver: i,
                        number: frame_number(&packet.rtp.payload),
                        arrived: tokio::time::Instant::now(),
                        handle: packet.stream_local_id,
                        sequence: packet.seq,
                        decoded_samples: pcm.len(),
                        non_silent: pcm.iter().any(|sample| sample.abs() > 1000),
                    });
                }
                if packet
                    .rtp
                    .payload
                    .iter()
                    .any(|b| !matches!(*b, 0xff | 0x7f))
                {
                    last_marked = tokio::time::Instant::now();
                    if !allowed.contains(&i) {
                        eprintln!(
                            "native-audio-boundary-failure {}",
                            json!({"probe":audio_probe_category(name),"source_index":source,"receiver_index":i,"allowed_indices":allowed,"sent_packets":sent_packets,"received_packets":received_packets[i],"non_silent_packets":counts[i]+1,
                                "stream":packet.stream_local_id,"sequence":packet.seq,"stamp":packet.rtp.timestamp,
                                // A frame of this talk carries its number. Any other
                                // sound shows its own pattern in the bytes.
                                "frame_number":frame_number(&packet.rtp.payload),"payload":&packet.rtp.payload[..]})
                        );
                    }
                    assert!(
                        allowed.contains(&i),
                        "{name}: source {} reached forbidden receiver {}",
                        peers[source].id,
                        peers[i].id
                    );
                    counts[i] += 1;
                }
            }
            _ => {}
        }
    }
    if !quiesced {
        eprintln!(
            "native-audio-quiescence-failure {}",
            json!({"probe":audio_probe_category(name),"source_index":source,"sent_packets":sent_packets,"minimum_tail_ms":300,"quiet_ms":200,"maximum_tail_ms":2000})
        );
    }
    assert!(
        quiesced,
        "{name}: source did not reach a bounded quiet boundary"
    );
    eprintln!("private-group audio {name}: source={source} allowed={allowed:?} frames={counts:?} sent={sent_packets} received={received_packets:?} source_timestamp_steps={timestamp_steps:?}");
    for i in allowed {
        if counts[*i] < minimum {
            eprintln!(
                "native-audio-minimum-failure {}",
                json!({"probe":audio_probe_category(name),"source_index":source,"receiver_index":i,"allowed_indices":allowed,"sent_packets":sent_packets,"received_packets":received_packets[*i],"non_silent_packets":counts[*i],"timestamp_step_min":timestamp_steps.map(|v|v.0),"timestamp_step_max":timestamp_steps.map(|v|v.1)})
            );
        }
        assert!(
            counts[*i] >= minimum,
            "{name}: too few marked frames: {counts:?}"
        );
    }
    original_sequences
}

#[cfg(feature = "test-support")]
async fn with_private_writer_and_sql_held(
    f: &Fixture,
    cid: &str,
    observe_media: impl std::future::Future<Output = ()>,
) {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    use futures_util::FutureExt;
    use std::panic::{resume_unwind, AssertUnwindSafe};

    let store = f.server.store.clone();
    let read = AuthorityScope::conversation(cid, AuthorityMode::Read).unwrap();
    let write = AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let owner = tokio::task::spawn_blocking(move || {
        let _writer =
            store.acquire_authority(&[write], &AuthorityWait::new(Duration::from_secs(3)))?;
        let code = match store.try_acquire_authority(&[read]) {
            Err(error) => error.code,
            Ok(_) => panic!("matching signaling Writer did not exclude a fresh Reader"),
        };
        assert_eq!(code, "authority-busy");
        store.with_exclusive_sql_held_for_test(|| {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(25))
        })
    });
    let entered = tokio::time::timeout(Duration::from_secs(5), entered_rx).await;
    let result = if matches!(entered, Ok(Ok(()))) {
        Some(
            AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(20), observe_media))
                .catch_unwind()
                .await,
        )
    } else {
        None
    };
    let release = release_tx.send(());
    let joined = owner.await;
    if let Some(Err(panic)) = result {
        resume_unwind(panic);
    }
    entered.expect("held SQL readiness timed out").unwrap();
    release.unwrap();
    joined.unwrap().unwrap().unwrap();
    result
        .unwrap()
        .unwrap()
        .expect("decode must continue before either held owner is released");
}

#[cfg(feature = "test-support")]
fn installed_private_endpoints(f: &Fixture) -> usize {
    f.server.service.private_audio_endpoints_for_test().unwrap()
}

#[tokio::test]
async fn production_disjoint_private_consultations_preserve_each_others_audio_and_return_independently(
) {
    disjoint_private_consultations(false, Renewal::None).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_private_candidate_revocation_stops_exact_audio_keeps_disjoint_public_route() {
    disjoint_private_consultations(true, Renewal::None).await;
}

#[path = "groups/credential_refresh.rs"]
mod credential_refresh;

#[cfg(feature = "test-support")]
#[path = "groups/lost_roster.rs"]
mod lost_roster;

/// Agent B asks the person who talks privately with A, and then A's caller on
/// hold. Neither may be asked, on whatever device, and nothing is recorded.
#[cfg(feature = "test-support")]
async fn nobody_is_asked_twice(f: &Fixture, peers: &[Peer], open: &Group) {
    let mut grant = Scope::collaboration(vec!["*".into()]);
    grant.operations.push("session.consult".into());
    let expires = chrono::Utc::now().timestamp() + 600;
    let key = f
        .server
        .store
        .issue(&peers[PB].identity, grant, expires)
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token.clone();
    let mut asker = CanonicalHttpClient::open(config).await.unwrap();
    for (person, name) in [(CA, "asked-in-a-talk"), (RA, "asked-on-hold")] {
        let mut command = open.command.clone();
        command.operation_id = name.into();
        command.connection_id = Some(peers[PB].id.clone());
        command.expected_revision = revision(f);
        command.intent = TransitionIntent::Consult {
            retained_connid: peers[RB].id.clone(),
            private_participants: vec![
                peers[PB].participant.clone(),
                peers[person].participant.clone(),
            ],
            hold_treatment: HoldTreatment::Silence,
        };
        let refused = asker.transition(command).await.unwrap_err();
        assert!(
            matches!(refused, connect_client::ClientError::Application(ref e)
                if e.code == "forbidden"),
            "{name}: {refused:?}"
        );
        let recorded = f.server.store.execute_operation_action(
            &key.id,
            OperationAction::Get {
                operation_id: name.into(),
            },
        );
        assert!(recorded.is_err(), "{name} was recorded");
    }
    assert_eq!(live_state(f, &open.record), Some("private"));
}

/// The two devices of the original call, in the order `RA`, `PA`.
async fn original_pair(
    f: &Fixture,
    mut clients: Vec<CanonicalClient>,
    cid: &str,
    sh: u16,
    th: u16,
) -> Vec<Peer> {
    let room = clients[1]
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let pid = |id: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == id)
            .unwrap()
            .participant_id
            .clone()
    };
    let pa = clients.pop().unwrap();
    let ra = clients.pop().unwrap();
    let make = |client, identity: String, participant, id: &str, h| Peer {
        client,
        config: None,
        identity,
        participant,
        id: id.into(),
        handle: h,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    };
    vec![
        make(
            ra,
            f.peer.identity_id.clone(),
            pid(&f.peer.identity_id),
            "codec-source",
            sh,
        ),
        make(
            pa,
            f.client.identity_id.clone(),
            pid(&f.client.identity_id),
            "codec-target",
            th,
        ),
    ]
}

/// A running call between two people who hear each other: `RA` and `PA`.
async fn public_call() -> (Fixture, Vec<Peer>, String) {
    let codecs::Running {
        f,
        clients,
        cid,
        sh,
        th,
    } = codecs::setup().await;
    let peers = original_pair(&f, clients, &cid, sh, th).await;
    (f, peers, cid)
}
/// How the private members renew their sign-in during their consultations.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Renewal {
    None,
    Free,
    /// Another holder has the Store when the first member's routes are staged.
    StoreHeld,
    /// That holder stays past the end of the first renewal's proof.
    StoreStaysHeld,
    /// Another holder has the first member's live metadata when that member's
    /// connection registers with the published credential.
    MediaHeld,
    /// The same holder, met before the credential is published: when the first
    /// member's routes are staged and the second member's are read.
    MediaHeldEarly,
    /// The first member first renews with the credential it already has, while
    /// another holder has that member's live metadata.
    UnchangedMediaHeld,
}
async fn disjoint_private_consultations(revoke_second_candidate: bool, renewal: Renewal) {
    let (mut f, mut peers, cid) = public_call().await;
    // Both ends of B accept before either offer is admitted, so each offer
    // addresses the other.
    for (index, name) in [
        (201, "groups-candidate-a"),
        (202, "groups-primary-b"),
        (203, "groups-remote-b"),
        (204, "groups-candidate-b"),
    ] {
        let peer = enroll(&f, &mut peers[PA].client, &cid, name, index, false).await;
        peers.push(peer);
    }
    for (index, id) in [(PB, "groups-primary-b"), (RB, "groups-remote-b")] {
        let peer = &mut peers[index];
        peer.id = id.into();
        peer.handle = offer_public_audio(
            &f,
            &mut peer.client,
            &cid,
            id,
            &peer.config.as_ref().unwrap().credential,
        )
        .await;
    }
    select(&f, &mut peers, &cid, PB, RB).await;
    select(&f, &mut peers, &cid, RB, PB).await;
    probe(&mut peers, RA, &[PA], "original-a-public").await;
    probe(&mut peers, PB, &[RB], "original-b-public").await;
    let a = begin(&f, &mut peers, &cid, "disjoint-consult-a", PA, RA, CA).await;
    probe(&mut peers, PA, &[CA], "a-private-before-b").await;
    probe(&mut peers, CA, &[PA], "a-private-reverse-before-b").await;
    wait_state(&f, &a.key.id, &a.command.operation_id, true).await;
    // Completed private work still owns the held receiver. A competing command
    // must fail before receipt/effect reservation, rather than strand return.
    let mut overlap = a.command.clone();
    overlap.operation_id = "overlapping-held-remote".into();
    overlap.connection_id = Some(peers[RA].id.clone());
    overlap.expected_revision = revision(&f);
    overlap.intent = TransitionIntent::Consult {
        retained_connid: peers[RB].id.clone(),
        private_participants: vec![peers[RA].participant.clone(), peers[CB].participant.clone()],
        hold_treatment: HoldTreatment::Silence,
    };
    let mut cfg = canonical_http_config(&f);
    cfg.credential = a.key.token.clone();
    let mut http = CanonicalHttpClient::open(cfg).await.unwrap();
    let error = http.transition(overlap).await.unwrap_err();
    assert!(
        matches!(error,connect_client::ClientError::Application(ref e) if e.code=="conflict"),
        "{error:?}"
    );
    let n: u64 = f.server.store.with_committed_sql_reader_for_test(|db| {
        db.query_row(
            "SELECT COUNT(*) FROM private_execution_operations WHERE operation_id='overlapping-held-remote'",
            [],
            |r| r.get(0),
        ).unwrap()
    }).unwrap();
    assert_eq!(n, 0);
    #[cfg(feature = "test-support")]
    {
        assert_eq!(live_state(&f, &a.record), Some("private"));
        nobody_is_asked_twice(&f, &peers, &a).await;
    }
    let b = begin(&f, &mut peers, &cid, "disjoint-consult-b", PB, RB, CB).await;
    for (source, target, name) in [
        (PA, CA, "both-a"),
        (CA, PA, "both-a-reverse"),
        (PB, CB, "both-b"),
        (CB, PB, "both-b-reverse"),
    ] {
        probe(&mut peers, source, &[target], name).await;
    }
    wait_state(&f, &b.key.id, &b.command.operation_id, true).await;
    #[cfg(feature = "test-support")]
    {
        assert_eq!(installed_private_endpoints(&f), 4);
        for group in [&a, &b] {
            assert_eq!(live_state(&f, &group.record), Some("private"));
        }
        with_private_writer_and_sql_held(&f, &cid, async {
            // Cross the legacy five-second Reader horizon while the real
            // matching Writer and SQL are still held. No media clock restart.
            tokio::time::sleep(Duration::from_secs(6)).await;
            for (source, receiver, name) in [
                (PA, CA, "held-private-a-forward"),
                (CA, PA, "held-private-a-reverse"),
                (PB, CB, "held-private-b-forward"),
            ] {
                let packets = probe_sequences(&mut peers, source, &[receiver], name, true).await;
                assert!(
                    packets
                        .iter()
                        .filter(|packet| {
                            packet.receiver == receiver
                                && packet.non_silent
                                && packet.decoded_samples == 160
                        })
                        .count()
                        > 10,
                    "{name}: insufficient fresh decoded PCM"
                );
            }
        })
        .await;
    }
    #[cfg(feature = "test-support")]
    if renewal == Renewal::StoreStaysHeld {
        credential_refresh::renewal_ends_busy_while_the_store_stays_held(&f, &mut peers, PA).await;
    }
    if renewal == Renewal::UnchangedMediaHeld {
        credential_refresh::renew_unchanged_while_the_media_is_held(&f, &mut peers, PA).await;
    }
    if renewal != Renewal::None {
        match renewal {
            Renewal::StoreHeld => {
                credential_refresh::rotate_while_the_store_is_held(&mut f, &mut peers, PA).await
            }
            Renewal::MediaHeld => {
                credential_refresh::rotate_while_the_media_is_held(
                    &mut f, &mut peers, PA, "install",
                )
                .await
            }
            Renewal::MediaHeldEarly => {
                credential_refresh::rotate_while_the_media_is_held(
                    &mut f, &mut peers, PA, "ordinary",
                )
                .await
            }
            _ => credential_refresh::rotate(&mut f, &mut peers, PA).await,
        }
        if renewal == Renewal::MediaHeldEarly {
            credential_refresh::rotate_while_the_media_is_held(&mut f, &mut peers, CA, "selection")
                .await;
        } else {
            credential_refresh::rotate(&mut f, &mut peers, CA).await;
        }
        credential_refresh::rotate(&mut f, &mut peers, CB).await;
        for (source, receiver, name) in [
            (PA, CA, "credential-refreshed-private-a"),
            (CA, PA, "credential-refreshed-private-a-reverse"),
            (PB, CB, "credential-refreshed-private-b"),
            (CB, PB, "credential-refreshed-private-b-reverse"),
        ] {
            probe(&mut peers, source, &[receiver], name).await;
        }
        #[cfg(feature = "test-support")]
        assert_eq!(installed_private_endpoints(&f), 4);
    }
    for (receiver, own_candidate, other_candidate) in [
        (PA, Some(CA), CB),
        (CA, Some(CA), CB),
        (PB, Some(CB), CA),
        (CB, Some(CB), CA),
        (RA, None, CA),
        (RB, None, CB),
    ] {
        let snapshot = peers[receiver]
            .client
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap();
        let raw = serde_json::to_string(&snapshot).unwrap();
        assert!(
            !raw.contains(&peers[other_candidate].id),
            "receiver={receiver}: unselected private group appeared in snapshot: {:?}",
            snapshot
                .items
                .iter()
                .filter(|item| item.to_string().contains(&peers[other_candidate].id))
                .collect::<Vec<_>>()
        );
        if let Some(own) = own_candidate {
            assert!(raw.contains(&peers[own].id));
        } else {
            assert!(!raw.contains(&peers[if other_candidate == CA { CB } else { CA }].id));
        }
    }
    for key in [&a.key.id, &b.key.id] {
        assert_eq!(
            f.server
                .store
                .context_for_session(key, "native-session")
                .err()
                .unwrap()
                .code,
            "private-context-required"
        );
    }
    restore(&f, &mut peers, &cid, &a).await;
    #[cfg(feature = "test-support")]
    {
        assert_eq!(installed_private_endpoints(&f), 2);
        assert_eq!(live_state(&f, &a.record), None);
        assert_eq!(live_state(&f, &b.record), Some("private"));
    }
    for (source, target, name) in [
        (PA, RA, "return-a-public"),
        (RA, PA, "return-a-public-reverse"),
        (PB, CB, "return-a-preserves-b"),
        (CB, PB, "return-a-preserves-b-reverse"),
    ] {
        probe(&mut peers, source, &[target], name).await;
    }
    if revoke_second_candidate {
        let candidate_token = &peers[CB].config.as_ref().unwrap().credential;
        let store = &f.server.store;
        let role = store.authenticate(candidate_token).unwrap();
        let operator = store.authenticate(&f.admin).unwrap();
        store.revoke(&operator, &role.credential_id).unwrap();
        assert!(store.authenticate(candidate_token).is_err());

        // Wait for the actual revoked signed transport to close, rejecting a
        // read timeout as closure evidence. The unrelated public pair is
        // then decoded and all other live receivers are checked for leakage.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match peers[CB].client.receive_native_media_datagram().await {
                    Ok(_) => continue,
                    Err(
                        connect_client::ClientError::Transport
                        | connect_client::ClientError::MediaEnded,
                    ) => break,
                    Err(error) => {
                        panic!("revoked transport did not report physical closure: {error:?}")
                    }
                }
            }
        })
        .await
        .expect("revoked private physical connection remained readable");
        peers[CB].live = false;
        wait_slots(&f, 4).await;
        // The server ends a consultation without its consultant itself. Its
        // own original pair hears each other again, and nobody else does.
        #[cfg(feature = "test-support")]
        tokio::time::timeout(Duration::from_secs(30), async {
            while installed_private_endpoints(&f) != 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the consultation outlived its consultant");
        for (source, receiver, name) in [
            (PB, RB, "revoked-private-primary-returns-to-its-own-remote"),
            (RB, PB, "revoked-private-remote-returns-to-its-own-primary"),
        ] {
            probe(&mut peers, source, &[receiver], name).await;
        }
        probe(&mut peers, PA, &[RA], "revoked-private-disjoint-public").await;
        probe(
            &mut peers,
            RA,
            &[PA],
            "revoked-private-disjoint-public-reverse",
        )
        .await;
        end_disjoint_private_fixture(f, peers, cid).await;
        return;
    }
    restore(&f, &mut peers, &cid, &b).await;
    #[cfg(feature = "test-support")]
    assert_eq!(installed_private_endpoints(&f), 0);
    // Returned original routes are reusable; this guard must not become a
    // permanent Session lock. Cancel a new zero-effect intention publicly.
    let mut again = a.command.clone();
    again.operation_id = "reuse-returned-original-routes".into();
    again.expected_revision = revision(&f);
    let mut cfg = canonical_http_config(&f);
    cfg.credential = a.key.token.clone();
    let mut reuse = CanonicalHttpClient::open(cfg).await.unwrap();
    let accepted = reuse.transition(again.clone()).await.unwrap();
    assert_eq!(
        serde_json::to_value(accepted.state).unwrap(),
        json!("accepted")
    );
    assert!(status(&f, &a.key.id, &again.operation_id)
        .await
        .effects
        .is_empty());
    reuse.request_value("operation.cancel",json!({"operation_id":again.operation_id,"reason":"qualified reuse, no new private leg"}),CommandScope {
        conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:again.connection_id.clone(),operation_id:Some("cancel-reused-returned-routes".into()),..Default::default()
    }).await.unwrap().ack().unwrap();
    let cancelled = status(&f, &a.key.id, &again.operation_id).await;
    assert_eq!(cancelled.state, OperationState::Cancelled);
    assert!(cancelled.effects.is_empty());
    for (source, target, name) in [
        (PA, RA, "return-b-preserves-a"),
        (PB, RB, "return-b-public"),
        (RB, PB, "return-b-public-reverse"),
    ] {
        probe(&mut peers, source, &[target], name).await;
    }
    wait_slots(&f, 4).await;
    for g in [&a, &b] {
        let done = status(&f, &g.key.id, &g.command.operation_id).await;
        assert_eq!(done.state, OperationState::Completed);
        assert_eq!(done.effects.len(), 1);
        assert_eq!(done.effects[0].attempt, 1);
    }
    end_disjoint_private_fixture(f, peers, cid).await;
}

async fn end_disjoint_private_fixture(f: Fixture, mut peers: Vec<Peer>, cid: String) {
    peers[PA]
        .client
        .session_command(Request {
            operation_id: "end-disjoint-private-session".into(),
            conversation_id: cid,
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(&f)),
            action: Action::End {
                reason_code: 1000,
                reason: "finished disjoint consultations".into(),
            },
        })
        .await
        .unwrap();
    wait_slots(&f, 0).await;
    #[cfg(feature = "test-support")]
    let service = f.server.service.clone();
    for p in peers {
        let result = p.client.shutdown().await;
        if p.live {
            result.unwrap();
        }
    }
    f.server.shutdown().await.unwrap();
    // Session.End and slot retirement can precede the original custodian's
    // durable cleanup and private alias removal. This checks completed teardown:
    // server shutdown joins that exact work. Retain the same Service so registry
    // destruction cannot satisfy the zero-owner check.
    #[cfg(feature = "test-support")]
    assert_eq!(service.private_audio_endpoints_for_test().unwrap(), 0);
}

#[path = "groups/handoff.rs"]
pub(crate) mod handoff;

#[path = "groups/preparation.rs"]
mod preparation;
#[path = "groups/replacement.rs"]
mod replacement;

#[path = "groups/sdk_movements.rs"]
mod sdk_movements;

#[path = "groups/later_guest.rs"]
mod later_guest;

#[path = "groups/kept_sound.rs"]
mod kept_sound;
