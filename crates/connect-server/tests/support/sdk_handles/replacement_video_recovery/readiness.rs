//! Actual original private decoding and unchanged decoder/epoch through commit.
//! The later cold-start recovery deliberately owns a fresh application decoder.
use super::*;
#[path = "readiness/failure_diagnostics.rs"]
mod failure_diagnostics;
use connect_client::{
    canonical::{NativeDecodedVideoReadiness, NativeReplacementReadiness, NativeReplacementReady},
    ClientError, NativeVideoFrame, NativeVideoPacket, VideoFrameAssembler,
};
use futures_util::FutureExt;
use sha2::{Digest, Sha256};
use std::{io::Read, panic::AssertUnwindSafe};
use tokio::time::{timeout_at, Instant};

pub(super) fn original_root_state(
    f: &Fixture,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
) -> Value {
    failure_diagnostics::original_root_state(f, command, root)
}

pub(super) fn file_sha256(path: &Path) -> String {
    let mut input = std::fs::File::open(path).unwrap();
    let mut hash = Sha256::new();
    let mut block = [0u8; 65536];
    loop {
        let n = input.read(&mut block).unwrap();
        if n == 0 {
            break;
        }
        hash.update(&block[..n]);
    }
    format!("{:x}", hash.finalize())
}
pub(super) struct OriginalPreparation {
    pub(super) record_id: String,
    /// E-e: the replace's operation ID (owner memory is keyed by it).
    pub(super) operation_id: String,
    pub(super) reservation_id: String,
    pub(super) expires_at: i64,
    pub(super) candidate_connection_id: String,
    pub(super) candidate_runtime_id: String,
    pub(super) generation: u64,
    pub(super) cutoff: Instant,
}
pub(super) fn original_cutoff(
    f: &Fixture,
    root: &connect_client::canonical::payloads::OperationUpdated,
) -> OriginalPreparation {
    // E-e: was the native_replacements row. The record is the public
    // update's; the reservation is the owner's candidate (its connection ID
    // is the reservation identity), with its expiry, runtime connection and
    // generation. Equality across reads still detects any change.
    let owner = f
        .server
        .service
        .replace_owner_for_test(root.operation_id.as_str())
        .expect("owner holds the original replace");
    let candidate = owner.candidate.expect("owner names the candidate");
    let (
        record_id,
        reservation_id,
        expires_at,
        candidate_connection_id,
        candidate_runtime_id,
        generation,
    ) = (
        root.record_id.as_ref().unwrap().as_str().to_owned(),
        candidate.connection_id.clone(),
        candidate.expires_at,
        candidate.connection_id,
        candidate.runtime_connection_id,
        candidate.generation,
    );
    assert_eq!(record_id, root.record_id.as_ref().unwrap().as_str());
    assert_eq!(generation, 2);
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let remaining = Duration::from_secs(u64::try_from(expires_at).unwrap())
        .checked_sub(wall)
        .expect("original replacement preparation expiry already passed");
    OriginalPreparation {
        record_id,
        operation_id: root.operation_id.as_str().to_owned(),
        reservation_id,
        expires_at,
        candidate_connection_id,
        candidate_runtime_id,
        generation,
        cutoff: Instant::now() + remaining,
    }
}
/// E-e: the replace's media phases in owner memory. Was the
/// `native_replacement_media_steps` rows (a replace-owned table D6 moves to
/// the owner) joined to their `operation_effects`. For each listed phase:
/// begun exactly once and recorded exactly once with `ok: true` (started and
/// confirmed); returns those owner entries, by phase, so later reads can be
/// compared unchanged.
pub(super) fn owner_media_phases(f: &Fixture, operation: &str, phases: &[&str]) -> Vec<String> {
    let owner = f
        .server
        .service
        .replace_owner_for_test(operation)
        .expect("owner holds the original replace");
    let mut rows = Vec::new();
    for phase in phases {
        let named = format!("phase: {phase:?}");
        for kind in ["MediaPhaseBegun", "MediaPhaseRecorded"] {
            let taken: Vec<&String> = owner
                .phases
                .iter()
                .filter(|p| p.starts_with(kind) && p.contains(&named))
                .collect();
            assert_eq!(taken.len(), 1, "{kind} {phase}: {owner:?}");
            if kind == "MediaPhaseRecorded" {
                assert!(taken[0].contains("ok: true"), "{phase}: {owner:?}");
            }
            rows.push(taken[0].clone());
        }
    }
    rows
}
#[cfg(feature = "test-support")]
pub(super) fn original_video_phase_rows(f: &Fixture, operation: &str) -> Vec<String> {
    owner_media_phases(f, operation, &["activate", "attach"])
}
#[cfg(feature = "test-support")]
pub(super) fn assert_same_original_preparation(
    before: &OriginalPreparation,
    after: &OriginalPreparation,
) {
    assert_eq!(
        (
            &before.record_id,
            &before.reservation_id,
            before.expires_at,
            &before.candidate_connection_id,
            &before.candidate_runtime_id,
            before.generation
        ),
        (
            &after.record_id,
            &after.reservation_id,
            after.expires_at,
            &after.candidate_connection_id,
            &after.candidate_runtime_id,
            after.generation
        )
    );
}
struct Decoder {
    child: tokio::process::Child,
    input: tokio::process::ChildStdin,
    output: tokio::process::ChildStdout,
    pid: u32,
    executable_sha256: String,
    outputs: u32,
}
impl Decoder {
    fn open(encoder: &Encoder, cutoff: Instant) -> Self {
        assert!(
            Instant::now() < cutoff,
            "original replacement expired before decoder launch"
        );
        assert_eq!(file_sha256(&encoder.executable), encoder.executable_sha256);
        let mut child = tokio::process::Command::new(&encoder.executable)
            .arg("--decode-vp8")
            .env_clear()
            .env("LANG", "C")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        eprintln!(
            "replacement decoder started: pid={pid} executable_sha256={}",
            encoder.executable_sha256
        );
        Self {
            pid,
            input: child.stdin.take().unwrap(),
            output: child.stdout.take().unwrap(),
            child,
            executable_sha256: encoder.executable_sha256.clone(),
            outputs: 0,
        }
    }
    async fn frame(
        &mut self,
        frame: &NativeVideoFrame,
        index: u32,
        arrived: Instant,
        cutoff: Instant,
    ) {
        assert_eq!(frame.timestamp_rtp, index * 3000);
        assert!(frame.encoded.len() >= 3 && frame.encoded.len() <= 256 * 1024);
        assert_eq!(frame.keyframe, frame.encoded[0] & 1 == 0);
        let until = cutoff.min(arrived + Duration::from_millis(200));
        assert!(
            Instant::now() < until,
            "original received frame aged out before decoding"
        );
        let mut request = Vec::from(&b"D8F1"[..]);
        request.extend(index.to_le_bytes());
        request.extend((frame.encoded.len() as u32).to_le_bytes());
        request.extend(u32::from(frame.keyframe).to_le_bytes());
        request.extend(&frame.encoded);
        let mut reply = [0u8; 32];
        timeout_at(until, async {
            self.input.write_all(&request).await.unwrap();
            self.output.read_exact(&mut reply).await.unwrap();
        })
        .await
        .expect("actual original VP8 decoder exceeded received frame age");
        let word = |at| u32::from_le_bytes(reply[at..at + 4].try_into().unwrap());
        assert_eq!(&reply[..4], b"V8D1");
        assert_eq!(word(4), index);
        assert_eq!(word(8), 1);
        assert_eq!(word(12), u32::from(frame.keyframe));
        assert_eq!((word(16), word(20)), (640, 360));
        assert_eq!(word(28), 256);
        assert!(
            (i64::from(word(24)) - i64::from(60 + 3 * index) * 256).abs() <= 3 * 256,
            "actual retained decoder source marker differs"
        );
        self.outputs += 1;
        eprintln!(
            "replacement decoder output: pid={} ordinal={index} keyframe={} encoded_sha256={:x} luma_sum={} outputs={} receive_to_decode_us={}",
            self.pid,
            frame.keyframe,
            Sha256::digest(&frame.encoded),
            word(24),
            self.outputs,
            arrived.elapsed().as_micros()
        );
    }
    async fn close(self, cutoff: Instant) -> bool {
        let Self {
            mut child,
            mut input,
            mut output,
            pid,
            executable_sha256,
            outputs,
        } = self;
        let mut extra = [0u8; 1];
        let stopped = timeout_at(cutoff, async {
            input.shutdown().await?;
            drop(input);
            let trailing = output.read(&mut extra).await?;
            let status = child.wait().await?;
            Ok::<_, std::io::Error>((trailing, status))
        })
        .await;
        match stopped {
            Ok(Ok((trailing, status))) => {
                eprintln!(
                    "replacement decoder joined: pid={} forced=false status={} trailing={} outputs={} executable_sha256={}",
                    pid, status, trailing, outputs, executable_sha256
                );
                status.success() && trailing == 0 && outputs == 2
            }
            error => {
                let kill = child.start_kill();
                let joined = child.wait().await;
                eprintln!(
                    "replacement decoder joined after failure: pid={} forced=true original={error:?} kill={kill:?} joined={joined:?}",
                    pid
                );
                false
            }
        }
    }
}
async fn audio(
    io: &mut NativeVideoDatagrams,
    preparation: &NativeReplacementReadiness,
    cutoff: Instant,
) -> u64 {
    use rvoip_uctp::substrate::{
        observe_native_media_datagram, pack, MediaDatagram, ObservedNativeMediaDatagram,
    };
    let pt = preparation.audio().payload_type;
    let codec = match pt {
        0 => json!({"name":"pcmu","params":{"sample_rate":8000,"channels":1,"payload_type":0}}),
        111 => {
            json!({"name":"opus","params":{"sample_rate":48000,"channels":1,"payload_type":111}})
        }
        _ => panic!("actual fixture codec differs from original selected PCMU/Opus"),
    };
    let mut decoder = readiness_audio::Decoder::selected(&codec).unwrap();
    let payload = decoder.encoded_silence().unwrap();
    let quantum = decoder.rate() / 50;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sequence = 0u16;
    timeout_at(cutoff,async {
        // Buffered downlink may decode before the first interval tick wins.
        // Complete only after actual uplink submission and usable downlink.
        while sequence == 0 || !decoder.usable() {
            tokio::select! {
                _=tick.tick()=>{
                    sequence=sequence.wrapping_add(1);
                    io.send(&pack(&MediaDatagram{flags:0,stream_local_id:preparation.audio().stream_local_id,
                        seq:u32::from(sequence),payload:rtp(pt,sequence,u32::from(sequence)*quantum,0x72727272,false,&payload).into()})).unwrap();
                }
                received=io.receive()=>{
                    let packet=received.unwrap();
                    assert!(packet.video_epoch.is_none(),"no private source video has been published yet");
                    let ObservedNativeMediaDatagram::Rtp(packet)=observe_native_media_datagram(&packet.bytes).unwrap() else{continue;};
                    if packet.stream_local_id!=preparation.audio().stream_local_id {continue;}
                    let packet=packet.rtp.into_packet();assert_eq!(packet.header.payload_type,pt);
                    decoder.decode(packet.header.ssrc,packet.header.sequence_number,packet.header.timestamp,&packet.payload).unwrap();
                }
            }
        }
    }).await.expect("original private audio did not actually decode before expiry");
    assert!(sequence > 0);
    assert!(decoder.samples() >= u64::from(decoder.rate()) * 60 / 1000);
    decoder.samples()
}
async fn video(
    io: &mut NativeVideoDatagrams,
    handle: u16,
    index: u32,
    cutoff: Instant,
) -> (NativeVideoFrame, sdk::VideoReceiveEpoch, Instant) {
    timeout_at(cutoff, async {
        let mut assembler = VideoFrameAssembler::default();
        let mut history = None;
        for _ in 0..4096 {
            let packet = io.receive().await.unwrap();
            let Some(epoch) = packet.video_epoch else {
                continue;
            };
            assert_eq!(
                u16::from_be_bytes(packet.bytes[2..4].try_into().unwrap()),
                handle
            );
            let rtp = NativeVideoPacket::parse(packet.bytes[24..].to_vec()).unwrap();
            assert_eq!(rtp.payload_type, 96);
            assert_eq!(rtp.timestamp_rtp, index * 3000);
            assert_eq!(rtp.ssrc, epoch.ssrc);
            assert!(io.is_current_video_receive_epoch(handle, &epoch).unwrap());
            if let Some(old) = &history {
                assert_eq!(old, &epoch);
            } else {
                history = Some(epoch);
            }
            if let Some(frame) = assembler.push(&rtp).unwrap() {
                return (frame, history.unwrap(), packet.received_at);
            }
        }
        panic!("bounded actual private/public video frame was not complete")
    })
    .await
    .expect("original received video exceeded original replacement deadline")
}
fn scope(command: &TransitionCommand) -> CommandScope {
    CommandScope {
        conversation_id: Some(command.conversation_id.clone()),
        session_id: Some(command.session_id.clone()),
        connection_id: command.connection_id.clone(),
        ..Default::default()
    }
}
pub(super) async fn submit(
    client: &mut CanonicalClient,
    ready: &NativeReplacementReady,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    cutoff: Instant,
) {
    for attempt in 0..8 {
        assert!(
            Instant::now() < cutoff,
            "original replacement expired before immutable ready"
        );
        match timeout_at(cutoff, client.confirm_native_replacement_ready(ready))
            .await
            .expect("original decoded ready deadline expired")
        {
            Ok(_) => return,
            Err(ClientError::Application(problem))
                if matches!(
                    problem.code.as_str(),
                    "authority-busy" | "storage-unavailable"
                ) && attempt < 7 =>
            {
                let status = timeout_at(
                    cutoff,
                    controller.operation_get(&command.operation_id, scope(command)),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(status.record_id, root.record_id);
                assert_eq!(status.operation_id, root.operation_id);
                let state = serde_json::to_value(status).unwrap();
                assert!(matches!(
                    state["state"].as_str(),
                    Some("preparing" | "ready" | "committing" | "completed")
                ));
                // Same original frozen observation, never another allocation.
                timeout_at(cutoff, tokio::time::sleep(Duration::from_millis(20)))
                    .await
                    .unwrap();
            }
            Err(error) => panic!("original physical decoded readiness refused: {error}"),
        }
    }
    unreachable!()
}
pub(super) async fn activate(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    client: &mut CanonicalClient,
    io: &mut NativeVideoDatagrams,
    encoder: &mut Encoder,
    source: &sdk::Stream,
    sequence: &mut u16,
    voice: u16,
    incoming: u16,
    camera: u16,
    publisher_receiver: &sdk::Stream,
    original_source_client: &sdk::Client,
    retained_client: &sdk::Client,
    retained_connection: &sdk::Connection,
    previous_retained_epoch: &sdk::VideoReceiveEpoch,
    target_sequence: &mut u16,
    cutoff: Instant,
) -> (Value, sdk::VideoReceiveEpoch) {
    let preparation = client.native_replacement_readiness().unwrap();
    assert_eq!(preparation.audio().stream_local_id, voice);
    assert_eq!(preparation.video().unwrap().stream_local_id, incoming);
    assert_eq!(
        (
            preparation.source_generation(),
            preparation.target_generation(),
            preparation.stream_revision()
        ),
        (1, 2, 2)
    );
    io.reset_video_receive_decoder(incoming).unwrap();
    let mut decoder = Decoder::open(encoder, cutoff);
    let original_pid = decoder.pid;
    // Join the original decoder before propagating any assertion/timeout from
    // this controlled phase, including an actual failure before ready capture.
    let work=AssertUnwindSafe(async {
        timeout_at(cutoff,async {
            let samples=audio(io,&preparation,cutoff).await;
            // Actual private output means preparation has reached its media
            // phase; publish a fresh source keyframe on that original route.
            let key=encoder.frame(1,true).await;assert_eq!(key[0]&1,0);
            publish(source,&key,1,sequence).await;
            let (frame,private_epoch,arrived)=video(io,incoming,1,cutoff).await;
            assert_eq!(frame.encoded,key);assert!(frame.keyframe);
            decoder.frame(&frame,1,arrived,cutoff).await;
            assert!(io.is_current_video_receive_epoch(incoming,&private_epoch).unwrap());
            let before=controller.operation_get(&command.operation_id,scope(command)).await.unwrap();
            assert_eq!(before.record_id,root.record_id);
            assert_eq!(serde_json::to_value(before).unwrap()["state"],"preparing",
                "actual private decoder output cannot commit without signed proof");
            let ready=preparation.with_decoded(samples,Some(NativeDecodedVideoReadiness{decoded_frames:1,decoded_keyframes:1})).unwrap();
            submit(client,&ready,controller,command,root,cutoff).await;
            let done=completed(f,controller,command).await;
            assert_eq!(done.record_id,root.record_id);
            assert_eq!(done.operation_id,root.operation_id);
            let done=serde_json::to_value(done).unwrap();assert_eq!(done["state"],"completed");
            assert_eq!(done["result"]["connection_id"],preparation.connection_id().unwrap());
            assert_eq!(done["result"]["generation"],2);
            // Deliberately interleave the other actual current publisher before
            // first public downlink. This used to prune the retired private
            // receiver registry row and mint a different decoder revision.
            assert!(!io.take_keyframe_request(camera,0x74657374).unwrap(),"no cached publisher hint may qualify");
            // Bounded in-memory baseline only; emit it solely if the original
            // receive fails. No new IO, retry, media read or acceptance rule.
            let stage_before = failure_diagnostics::safe_media_sample(
                f, original_source_client, retained_client, retained_connection, publisher_receiver, io);
            let first_sequence = *target_sequence;
            raw_publish(io,camera,&key,1,target_sequence);
            let uplink=AssertUnwindSafe(receive(publisher_receiver,1)).catch_unwind().await;
            let (uplink,uplink_epoch)=match uplink {
                Ok(value)=>value,
                Err(original)=>{
                    // Diagnostics cannot replace the original receive failure or
                    // bypass the outer decoder's original natural cleanup.
                    let _=std::panic::catch_unwind(AssertUnwindSafe(||
                        failure_diagnostics::public_uplink(f,command,root,
                            preparation.connection_id().unwrap(),publisher_receiver,
                            &stage_before,
                            &failure_diagnostics::safe_media_sample(f,original_source_client,
                                retained_client,retained_connection,publisher_receiver,io),
                            camera,first_sequence,*target_sequence,previous_retained_epoch)));
                    std::panic::resume_unwind(original)
                }
            };
            assert_eq!(uplink,key);decode(f.temp.path(),&uplink,1).await;
            // An actually received PLI must match the target's current SIGNED
            // publisher notice; remote decode alone cannot prove that notice.
            let metadata_until=cutoff.min(Instant::now()+Duration::from_secs(2));let mut observed=false;
            for _ in 0..8 {
                let requested=Instant::now();assert!(requested<metadata_until);
                timeout_at(metadata_until,publisher_receiver.request_keyframe(options())).await.unwrap().unwrap();
                let until=metadata_until.min(requested+Duration::from_millis(100));
                loop {
                    let read=timeout_at(until,io.receive()).await;
                    if let Ok(result)=read {result.unwrap();}
                    if io.take_keyframe_request(camera,0x74657374).unwrap(){observed=true;break;}
                    if Instant::now()>=until{break;}
                }
                if observed {break;}
            }
            assert!(observed,"actual target publisher signed metadata/feedback did not become current");
            assert!(!io.take_keyframe_request(camera,0x74657374).unwrap(),"original hint must be consumed once");
            // Preserve the shared source's existing 100ms feedback limit before
            // the later cold-decoder control. This consumes the SAME cutoff.
            timeout_at(cutoff,tokio::time::sleep(Duration::from_millis(100))).await.unwrap();
            eprintln!("replacement public publisher interleave: remote_key_decoded=true current_signed_publisher_hint=true consumed_once=true receiver_epoch={} receiver_revision={}",uplink_epoch.epoch,uplink_epoch.revision);
            // Decoder and actual signed receive epoch remain unchanged across
            // commit. A real interframe, not another keyframe, must decode.
            let delta=encoder.frame(2,false).await;assert_eq!(delta[0]&1,1);
            publish(source,&delta,2,sequence).await;
            let (frame,public_epoch,arrived)=video(io,incoming,2,cutoff).await;
            assert_eq!(frame.encoded,delta);assert!(!frame.keyframe);
            assert_eq!(public_epoch,private_epoch,"original native decoder epoch changed at commit");
            assert_eq!(decoder.pid,original_pid);
            decoder.frame(&frame,2,arrived,cutoff).await;
            assert_eq!(decoder.outputs,2);
            eprintln!("replacement private/public decode: pid={original_pid} audio_samples={samples} same_epoch=true same_decoder=true original_private_rtp=3000 original_public_interframe_rtp=6000");
            (done, public_epoch)
        }).await.expect("original replacement decoder phase exceeded its original cutoff")
    }).catch_unwind().await;
    let joined = decoder.close(cutoff).await;
    let done = match work {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    assert!(
        joined,
        "original retained VP8 decoder did not join naturally"
    );
    // This is an explicit application-decoder restart for the existing recovery
    // test, not a production commit reset or a changed server/source epoch.
    io.reset_video_receive_decoder(incoming).unwrap();
    done
}

// Read this exact frame on the old SDK route alongside the private route.
// Both futures stay inside the caller's original cutoff and decoder custody.
async fn with_original_receive<T>(
    old: Option<(&sdk::Stream, &sdk::VideoReceiveEpoch)>,
    index: u32,
    expected: &[u8],
    private: impl std::future::Future<Output = T>,
) -> T {
    let (value, ()) = tokio::join!(private, async {
        if let Some((receiver, original_epoch)) = old {
            let (bytes, epoch) = receive(receiver, index).await;
            assert_eq!(bytes, expected);
            assert_eq!(&epoch, original_epoch);
        }
    });
    value
}

// The source is already running: the candidate receives a genuine interframe
// first. No private keyframe is encoded until its actual current PLI is received
// by the retained source. This happens before any target audio is sent and
// before signed decoded readiness/ordinary public ownership can exist.
pub(super) async fn private_bootstrap(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    client: &mut CanonicalClient,
    io: &mut NativeVideoDatagrams,
    encoder: &mut Encoder,
    source: &sdk::Stream,
    sequence: &mut u16,
    incoming: u16,
    original_cutoff: Instant,
    lose_first_hint: bool,
    mode: u8,
    original: &OriginalPreparation,
    old_receiver: &sdk::Stream,
    old_receiver_epoch: &sdk::VideoReceiveEpoch,
) -> Option<NativeReplacementReady> {
    let cutoff = original_cutoff.min(Instant::now() + Duration::from_secs(8));
    let old = (mode >= 14).then_some((old_receiver, old_receiver_epoch));
    let preparation = client.native_replacement_readiness().unwrap();
    assert_eq!(preparation.video().unwrap().stream_local_id, incoming);
    io.reset_video_receive_decoder(incoming).unwrap();
    let mut decoder = Decoder::open(encoder, cutoff);
    let pid = decoder.pid;
    let work = AssertUnwindSafe(async {
        timeout_at(cutoff, async {
            if mode == 13 {
                // Consume the SAME eight-second decoder phase and original
                // reservation; do not renew a credential, root or cutoff.
                let after_original_start_read = Instant::now() + Duration::from_millis(5100);
                assert!(after_original_start_read < cutoff);
                tokio::time::sleep_until(after_original_start_read).await;
                assert_original_preparation(f, original);
                assert_unpublished(f, original);
                let status = controller.operation_get(&command.operation_id, scope(command)).await.unwrap();
                assert_eq!(status.record_id, root.record_id);
                assert_eq!(serde_json::to_value(status).unwrap()["state"], "preparing");
            }
            assert!(matches!(source.receive_video_feedback(
                sdk::RequestOptions::new(Duration::from_millis(30)).unwrap(),
            ).await, Err(error) if error.kind == sdk::ErrorKind::Deadline),
                "a cached source hint cannot qualify private bootstrap");
            let delta = encoder.frame(1, false).await;
            assert_eq!(delta[0] & 1, 1);
            publish(source, &delta, 1, sequence).await;
            // Keep the SAME native reader polled even after the delta frame
            // completes while its fresh source hint is still pending.
            let mut assembler = VideoFrameAssembler::default();
            let mut captured = None;
            let mut first = None;
            let mut history = None;
            let pending_hint = source.receive_video_feedback(options());
            tokio::pin!(pending_hint);
            with_original_receive(old, 1, &delta, async {
                loop {
                    tokio::select! {
                        hint = &mut pending_hint, if first.is_none() => { first = Some(hint.unwrap()); },
                        packet = io.receive() => {
                            let packet = packet.unwrap();
                            if let Some(epoch) = packet.video_epoch {
                                assert_eq!(u16::from_be_bytes(packet.bytes[2..4].try_into().unwrap()), incoming);
                                let rtp = NativeVideoPacket::parse(packet.bytes[24..].to_vec()).unwrap();
                                assert_eq!((rtp.payload_type, rtp.timestamp_rtp, rtp.ssrc), (96, 3000, epoch.ssrc));
                                assert!(io.is_current_video_receive_epoch(incoming, &epoch).unwrap());
                                if let Some(old) = &history { assert_eq!(old, &epoch); } else { history = Some(epoch.clone()); }
                                if let Some(frame) = assembler.push(&rtp).unwrap() {
                                    assert!(captured.replace((frame, epoch, packet.received_at)).is_none());
                                }
                            }
                        },
                    }
                    if captured.is_some() && first.is_some() { break; }
                }
            }).await;
            let (frame, epoch, _) = captured.unwrap();
            let first_hint = first.unwrap();
            assert_eq!(frame.encoded, delta); assert!(!frame.keyframe);
            assert_eq!(first_hint.ssrc(), 0x74657374);
            assert!(source.video_feedback_is_current(&first_hint).unwrap());
            let first_sequence = first_hint.datagram_sequence();
            let hint = if lose_first_hint {
                // Intentionally lose ONE actual source hint. Keep the same
                // original receiver polling while NO additional video frame
                // exists. No request, frame, timestamp or root is replayed.
                let expired = Instant::now() + first_hint.expires_in() + Duration::from_millis(5);
                loop {
                    tokio::select! {biased;
                        _ = tokio::time::sleep_until(expired) => break,
                        packet = io.receive() => {
                            assert!(packet.unwrap().video_epoch.is_none(), "source video was not withheld");
                        },
                    }
                }
                assert!(!source.video_feedback_is_current(&first_hint).unwrap());
                drop(first_hint);
                let next = source.receive_video_feedback(options());
                tokio::pin!(next);
                let hint = loop {
                    tokio::select! {biased;
                        hint = &mut next => break hint.unwrap(),
                        packet = io.receive() => {
                            assert!(packet.unwrap().video_epoch.is_none(), "another video frame rescued bootstrap");
                        },
                    }
                };
                assert!(hint.datagram_sequence().wrapping_sub(first_sequence) > 0);
                hint
            } else { first_hint };
            assert!(source.video_feedback_is_current(&hint).unwrap());
            assert!(hint.expires_in() > Duration::ZERO && hint.expires_in() <= Duration::from_millis(200));
            // Fresh current hint is the only reason to force this keyframe.
            // The preceding interframe was never submitted to the cold decoder.
            let key = encoder.frame(2, source.video_feedback_is_current(&hint).unwrap()).await;
            assert_eq!(key[0] & 1, 0);
            drop(hint);
            publish(source, &key, 2, sequence).await;
            let (frame, private_epoch, arrived) =
                with_original_receive(old, 2, &key, video(io, incoming, 2, cutoff)).await;
            assert_eq!(private_epoch, epoch); assert_eq!(frame.encoded, key); assert!(frame.keyframe);
            decoder.frame(&frame, 2, arrived, cutoff).await;
            assert_eq!(decoder.outputs, 1);
            let before = controller.operation_get(&command.operation_id, scope(command)).await.unwrap();
            assert_eq!(before.record_id, root.record_id);
            assert_eq!(serde_json::to_value(before).unwrap()["state"], "preparing");
            let confirmed: u64 = rusqlite::Connection::open(&f.config.database).unwrap().query_row(
                "SELECT count(*) FROM native_replacement_media_steps WHERE operation_record_id=?1 AND phase='readiness' AND observation_json IS NOT NULL",
                [root.record_id.as_ref().unwrap().as_str()], |row| row.get(0),
            ).unwrap();
            assert_eq!(confirmed, 0, "bootstrap hint inferred decoded readiness");
            // Only AFTER genuine private video decoding do we pump target
            // audio and build the unchanged signed private readiness proof.
            let samples = audio(io, &preparation, cutoff).await;
            let ready = preparation.with_decoded(samples, Some(NativeDecodedVideoReadiness {
                decoded_frames: 1, decoded_keyframes: 1,
            })).unwrap();
            if mode >= 14 {
                assert_original_preparation(f, original);
                assert_unpublished(f, original);
                // Join the same real decoder before waiting for a later
                // boundary. Two PRIVATE outputs satisfy its unchanged natural
                // join contract; neither is public activation evidence.
                let delta = encoder.frame(3, false).await; assert_eq!(delta[0] & 1, 1);
                publish(source, &delta, 3, sequence).await;
                let (frame, same, arrived) =
                    with_original_receive(old, 3, &delta, video(io, incoming, 3, cutoff)).await;
                assert_eq!(same, private_epoch); assert_eq!(frame.encoded, delta);
                decoder.frame(&frame, 3, arrived, cutoff).await;
                assert_eq!(decoder.outputs, 2);
                return Some(ready);
            }
            submit(client, &ready, controller, command, root, cutoff).await;
            let done = completed(f, controller, command).await;
            assert_eq!(done.record_id, root.record_id); assert_eq!(done.operation_id, root.operation_id);
            let done = serde_json::to_value(done).unwrap();
            assert_eq!(done["state"], "completed"); assert_eq!(done["result"]["generation"], 2);
            let delta = encoder.frame(3, false).await; assert_eq!(delta[0] & 1, 1);
            publish(source, &delta, 3, sequence).await;
            let (frame, public_epoch, arrived) = video(io, incoming, 3, cutoff).await;
            assert_eq!(public_epoch, private_epoch); assert_eq!(frame.encoded, delta);
            assert_eq!(decoder.pid, pid); decoder.frame(&frame, 3, arrived, cutoff).await;
            assert_eq!(decoder.outputs, 2);
            eprintln!("private delta bootstrap: first_hint_lost={lose_first_hint} genuine_private_hint=true key_only_after_hint=true video_before_target_audio=true same_root=true same_epoch=true same_decoder=true");
            assert_original_preparation(f, original);
            None
        }).await.expect("private bootstrap exceeded the unchanged original eight-second/captured preparation bound")
    }).catch_unwind().await;
    let joined = decoder.close(cutoff).await;
    let frozen = match work {
        Ok(frozen) => frozen,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    assert!(
        joined,
        "original private bootstrap decoder did not join naturally"
    );
    frozen
}

pub(super) async fn wait_for_original_expiry(original: &OriginalPreparation) {
    // The projected monotonic cutoff bounds pre-expiry media work. The
    // Store expires this reservation against Unix wall time. Confirm that
    // same boundary before testing the original operation after expiry.
    tokio::time::sleep_until(original.cutoff).await;
    while chrono::Utc::now().timestamp() < original.expires_at {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn assert_original_preparation(f: &Fixture, original: &OriginalPreparation) {
    // E-e: the reservation is the owner's candidate (see original_cutoff).
    let c = f
        .server
        .service
        .replace_owner_for_test(&original.operation_id)
        .and_then(|o| o.candidate)
        .expect("owner names the candidate");
    let actual = (
        c.connection_id.clone(),
        c.expires_at,
        c.connection_id,
        c.runtime_connection_id,
        c.generation,
    );
    assert_eq!(
        actual,
        (
            original.reservation_id.clone(),
            original.expires_at,
            original.candidate_connection_id.clone(),
            original.candidate_runtime_id.clone(),
            original.generation
        )
    );
}
fn assert_unpublished(f: &Fixture, original: &OriginalPreparation) {
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    let ready: u64 = c
        .query_row(
            "SELECT count(*) FROM journal WHERE kind='connection_ready' AND operation_record_id=?1",
            [&original.record_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        ready, 0,
        "original private decoder output cannot publish Ready"
    );
    let live: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM connections WHERE id=?1 AND state IN ('ready','active'))",
            [&original.candidate_connection_id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        !live,
        "original target must never become ordinary live media"
    );
    let observed: u64 = c.query_row("SELECT count(*) FROM native_replacement_media_steps WHERE operation_record_id=?1 AND phase='readiness' AND observation_json IS NOT NULL",
        [&original.record_id],|r|r.get(0)).unwrap();
    assert_eq!(
        observed, 0,
        "genuine private decoding is not a submitted signed Ready"
    );
}
async fn no_new_private_frame(
    io: &mut NativeVideoDatagrams,
    source: &sdk::Stream,
    old_receiver: &sdk::Stream,
    encoder: &mut Encoder,
    sequence: &mut u16,
) {
    // This new original frame did not exist before expiry/revocation/cancel.
    // The original old receiver must still work; queued earlier bytes are not
    // silently called post-boundary authorization.
    let key = encoder.frame(4, true).await;
    publish(source, &key, 4, sequence).await;
    let (old, _) = receive(old_receiver, 4).await;
    assert_eq!(old, key, "ordinary old connection must remain usable");
    let _ = timeout_at(Instant::now() + Duration::from_millis(300), async {
        loop {
            match io.receive().await {
                Ok(packet) if packet.video_epoch.is_some() => {
                    let frame = NativeVideoPacket::parse(packet.bytes[24..].to_vec()).unwrap();
                    assert_ne!(
                        frame.timestamp_rtp,
                        4 * 3000,
                        "new video crossed a failed original authority boundary"
                    );
                }
                Ok(_) => {}
                Err(ClientError::Transport | ClientError::MediaEnded | ClientError::Cancelled) => {
                    break
                }
                Err(error) => panic!("unexpected original private reader error: {error}"),
            }
        }
    })
    .await;
}
#[cfg(feature = "test-support")]
pub(super) async fn refuse_original_boundary(
    f: &Fixture,
    command: &TransitionCommand,
    original: &OriginalPreparation,
    origin: &connect_store::NativeReplacementOrigin,
    client: &mut CanonicalClient,
    ready: &NativeReplacementReady,
    io: &mut NativeVideoDatagrams,
    encoder: &mut Encoder,
    source: &sdk::Stream,
    old_receiver: &sdk::Stream,
    sequence: &mut u16,
    operator_credential: &str,
    mode: u8,
) {
    assert!(matches!(mode, 14 | 15));
    assert_original_preparation(f, original);
    assert_unpublished(f, original);
    if mode == 14 {
        wait_for_original_expiry(original).await;
    } else {
        assert!(Instant::now() < original.cutoff);
        let admin = f.server.store.authenticate(&f.admin).unwrap();
        let store = f.server.store.clone();
        let credential = operator_credential.to_owned();
        tokio::task::spawn_blocking(move || store.revoke(&admin, &credential))
            .await
            .unwrap()
            .unwrap();
        assert!(f.server.store.revalidate(operator_credential).is_err());
    }
    // This exact original metadata origin grants no IO. Its fresh Store read
    // must refuse independently of a concurrent physical teardown.
    assert_eq!(origin.record_id(), original.record_id);
    let current = f
        .server
        .store
        .native_replacement_context(origin)
        .err()
        .expect("expired/revoked original Store authority remained current");
    assert!(
        if mode == 15 {
            matches!(current.code.as_str(), "unauthorized" | "forbidden")
        } else {
            current.code == "forbidden"
        },
        "{current}"
    );
    if mode == 14 {
        // Let the original cleanup naturally reach the missing-preparation branch.
        // Reuse the existing three-second exact retirement bound without a new
        // reservation, cancellation, root or raw state change.
        original_target_retired_under(f, original, true).await;
    }
    // Same actual target, same frozen decoded observation and root. A local
    // refusal qualifies only with the original terminal record AND exact Core
    // retirement; arbitrary transport uncertainty is never sufficient.
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        if mode == 14 {
            // The same original physical control must still be usable. This
            // read does not authorize Ready or renew any preparation lifetime.
            let observed = client
                .operation_get(
                    &command.operation_id,
                    CommandScope {
                        conversation_id: Some(command.conversation_id.clone()),
                        session_id: Some(command.session_id.clone()),
                        connection_id: command.connection_id.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            assert_eq!(
                observed.record_id.as_ref().map(|record| record.as_str()),
                Some(original.record_id.as_str())
            );
            assert_eq!(
                observed.operation_id.as_str(),
                command.operation_id.as_str()
            );
        }
        client.confirm_native_replacement_ready(ready).await
    })
    .await
    .expect("original signed Ready refusal did not settle");
    match result {
        Err(ClientError::Application(problem)) => {
            // Revoked original operator resolves as unauthorized; a concurrent
            // genuine root retirement may already refuse the live preparation.
            let refused = if mode == 15 {
                matches!(problem.code.as_str(),"unauthorized"|"forbidden"|"not-ready")
            } else {
                problem.code == "forbidden"
            };
            assert!(refused,"{problem}");
        },
        Err(ClientError::Protocol|ClientError::Transport|ClientError::MediaEnded) => {
            assert_ne!(mode, 14, "expiry regression requires the same original control to deliver its signed denial");
            original_target_retired(f, original).await;
        },
        Err(error) => panic!("expected actual current-authority refusal or proven original target retirement, got {error}"),
        Ok(_) => panic!("expired or revoked original authority accepted signed Ready"),
    }
    no_new_private_frame(io, source, old_receiver, encoder, sequence).await;
    assert_original_preparation(f, original);
    assert_unpublished(f, original);
    let (operation, state): (String, String) = rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT operation_id,state FROM operations WHERE record_id=?1",
            [&original.record_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(operation, command.operation_id);
    assert!(!matches!(state.as_str(), "ready" | "committing"));
    if state == "completed" {
        original_target_retired(f, original).await;
    }
}
#[cfg(feature = "test-support")]
pub(super) async fn refuse_cancelled_target(
    f: &Fixture,
    command: &TransitionCommand,
    original: &OriginalPreparation,
    origin: &connect_store::NativeReplacementOrigin,
    io: &mut NativeVideoDatagrams,
    encoder: &mut Encoder,
    source: &sdk::Stream,
    old_receiver: &sdk::Stream,
    sequence: &mut u16,
) {
    // Caller has naturally joined the exact original physical target. Never
    // open a successor to submit a continuation for this cancelled owner.
    assert!(Instant::now() < original.cutoff);
    original_target_retired(f, original).await;
    let current = f
        .server
        .store
        .native_replacement_context(origin)
        .err()
        .expect("cancelled original Store authority remained current");
    assert_eq!(current.code, "forbidden");
    no_new_private_frame(io, source, old_receiver, encoder, sequence).await;
    assert_original_preparation(f, original);
    assert_unpublished(f, original);
    let operation: String = rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT operation_id FROM operations WHERE record_id=?1",
            [&original.record_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(operation, command.operation_id);
}

#[cfg(feature = "test-support")]
async fn original_target_retired(f: &Fixture, original: &OriginalPreparation) {
    original_target_retired_under(f, original, false).await;
}
async fn original_target_retired_under(
    f: &Fixture,
    original: &OriginalPreparation,
    require_unregistered: bool,
) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (state, result): (String, Option<String>) =
                rusqlite::Connection::open(&f.config.database)
                    .unwrap()
                    .query_row(
                        "SELECT state,result_json FROM operations WHERE record_id=?1",
                        [&original.record_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap();
            assert!(!matches!(state.as_str(), "ready" | "committing"));
            let stopped = state == "completed"
                && result.as_ref().is_some_and(|raw| {
                    let value: serde_json::Value = serde_json::from_str(raw).unwrap();
                    value["activation_state"] == "stopped" && value["readiness"].is_null()
                });
            assert!(
                state != "completed" || stopped,
                "successful activation cannot qualify retirement"
            );
            let absent = {
                #[cfg(feature = "test-support")]
                {
                    let session = f
                        .server
                        .service
                        .canonical_session_metadata_for_test("native-session")
                        .unwrap();
                    let held = session.read().unwrap();
                    !held
                        .connections
                        .contains_key(&rvoip_core::ids::ConnectionId::from_string(
                            original.candidate_runtime_id.clone(),
                        ))
                }
                #[cfg(not(feature = "test-support"))]
                {
                    panic!("exact original Core retirement control requires test-support");
                }
            };
            #[cfg(feature = "test-support")]
            let unregistered = !require_unregistered
                || !f
                    .server
                    .service
                    .canonical_replacement_preparation_registered_for_test(&original.record_id)
                    .unwrap();
            #[cfg(not(feature = "test-support"))]
            let unregistered = !require_unregistered;
            if (matches!(state.as_str(), "failed" | "cancelled") || stopped)
                && absent
                && unregistered
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("original target terminal record and exact Core retirement did not join");
}

// Real six-source, four-participant, two-Session production regression.
#[path = "representative.rs"]
mod representative;

#[cfg(feature = "test-support")]
#[path = "readiness/surviving_epoch.rs"]
pub(super) mod surviving_epoch;

#[cfg(feature = "test-support")]
#[path = "readiness/ready_replay.rs"]
pub(super) mod ready_replay;

#[cfg(feature = "test-support")]
#[path = "readiness/publisher_epoch.rs"]
pub(super) mod publisher_epoch;
