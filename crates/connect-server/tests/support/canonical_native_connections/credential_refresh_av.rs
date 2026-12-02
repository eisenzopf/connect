//! Live signed credential rotation on the same physical Native QUIC A/V
//! handles. The durable recorder is held independently of packet publication.
use super::*;
use connect_client::{canonical::NativeDatagrams, NativeVideoFrame, VideoFrameAssembler};
use connect_store::{AuthorityMode, AuthorityScope};
use futures_util::FutureExt;
use rusqlite::{Connection, OpenFlags};
use rvoip_uctp::substrate::{self, MediaDatagram};
use std::panic::{self, AssertUnwindSafe};
use tokio::time::{self, Instant};

#[path = "consultation/groups/replacement/decoded_readiness/video.rs"]
mod decoder;

const CHANGING: &str = "refresh-av-changed-owner";
const SIBLING: &str = "refresh-av-changed-remote";
const OTHER_OWNER: &str = "refresh-av-unrelated-owner";
const OTHER_REMOTE: &str = "refresh-av-unrelated-remote";
const VP8: &[u8] = include_bytes!("../../fixtures/gate6-vp8-black-640x360.vp8");

struct Peer {
    client: CanonicalClient,
    route: Route,
}
struct Route {
    packets: NativeDatagrams,
    outgoing: [u16; 2],
    incoming: [u16; 2],
    ssrc: u32,
    sequence: u16,
    assembler: VideoFrameAssembler,
}
#[derive(Clone, Copy)]
struct Marker {
    audio: u8,
    phase: u32,
}
struct Captured {
    audible_samples: usize,
    frames: usize,
    decoded: Option<NativeVideoFrame>,
    span: [Option<(Instant, Instant)>; 2],
}
impl Captured {
    fn note(&mut self, medium: usize) {
        let now = Instant::now();
        self.span[medium].get_or_insert((now, now)).1 = now;
    }

    fn sustained(&self) -> bool {
        self.span.iter().all(|span| {
            span.is_some_and(|(first, last)| last - first >= Duration::from_millis(400))
        })
    }
}
impl Peer {
    async fn open(
        f: &Fixture,
        config: &CanonicalClientConfig,
        mut client: CanonicalClient,
        cid: &str,
        session: &str,
        id: &str,
        ssrc: u32,
    ) -> Self {
        let offer = format!("{id}-offer");
        let answer = negotiate_media_payload_in(
            &mut client,
            cid,
            session,
            &offer,
            id,
            json!({
                "substrate":"quic",
                "capabilities":av_capabilities(),
                "streams_offered":[
                    {"id":format!("{id}-audio"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
                    {"id":format!("{id}-video"),"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}
                ]
            }),
        )
        .await;
        wait_native_operation(f, &config.credential, cid, &offer).await;
        let outgoing =
            ["audio", "video"].map(|medium| stream_handle(&answer, &format!("{id}-{medium}")));
        let packets = client.claim_native_datagrams().unwrap();
        Self {
            client,
            route: Route {
                packets,
                outgoing,
                incoming: [outgoing[0], 0],
                ssrc,
                sequence: 1,
                assembler: VideoFrameAssembler::default(),
            },
        }
    }

    async fn select(&mut self, cid: &str, session: &str, id: &str, remote: &str) {
        let scope = CommandScope {
            conversation_id: Some(cid.to_owned()),
            session_id: Some(session.to_owned()),
            connection_id: Some(id.to_owned()),
            operation_id: Some(format!("{id}-select")),
            expected_revision: Some(1),
            ..Default::default()
        };
        let request = json!({"subscriptions":[
            {"strm_id":format!("{remote}-audio")},
            {"strm_id":format!("{remote}-video")}
        ]});
        let cutoff = Instant::now() + Duration::from_secs(8);
        let envelope = time::timeout_at(
            cutoff,
            self.client
                .send_value("stream.subscribe", request.clone(), scope.clone()),
        )
        .await
        .unwrap()
        .unwrap();
        let (setup, completion) = finish_original_control(
            &mut self.client,
            scope,
            envelope,
            "stream.subscribe",
            request,
            "completed",
            Some(av_capabilities()),
            cutoff,
        )
        .await;
        assert_eq!(completion.original()["payload"]["state"], "completed");
        let setup = setup.expect("the actual VP8 receive selection needs a transport offer");
        self.route.outgoing = ["audio", "video"].map(|medium| {
            find_handle(&setup, &format!("{id}-{medium}"))
                .unwrap_or_else(|| self.route.outgoing[usize::from(medium == "video")])
        });
        self.route.incoming = [
            find_handle(&setup, &format!("{remote}-audio")).unwrap_or(self.route.outgoing[0]),
            stream_handle(&setup, &format!("{remote}-video")),
        ];
    }
}
impl Route {
    fn datagram(&self, marker: Marker, video: bool) -> Vec<u8> {
        let payload: Vec<u8> = if video {
            std::iter::once(0x10).chain(VP8.iter().copied()).collect()
        } else {
            (0..160)
                .map(|index| {
                    if index % 16 < 8 {
                        marker.audio
                    } else {
                        marker.audio ^ 0x80
                    }
                })
                .collect()
        };
        let timestamp = if video {
            self.next_video_timestamp()
        } else {
            u32::from(self.sequence) * 160
        };
        let mut rtp = vec![0x80, if video { 0x80 | 96 } else { 0 }];
        let stream_sequence = if video {
            self.sequence / 2
        } else {
            self.sequence
        };
        rtp.extend_from_slice(&stream_sequence.to_be_bytes());
        rtp.extend_from_slice(&timestamp.to_be_bytes());
        rtp.extend_from_slice(&(self.ssrc + u32::from(video)).to_be_bytes());
        rtp.extend_from_slice(&payload);
        substrate::pack(&MediaDatagram {
            flags: 0,
            stream_local_id: self.outgoing[usize::from(video)],
            seq: u32::from(stream_sequence),
            payload: rtp.into(),
        })
        .to_vec()
    }

    fn next_video_timestamp(&self) -> u32 {
        u32::from(self.sequence) * 1_800
    }

    async fn observe(
        &mut self,
        marker: Marker,
        minimum_video: u32,
        absent: bool,
    ) -> Result<(), String> {
        let cutoff = Instant::now() + Duration::from_millis(760);
        let mut tick = time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut captured = Captured {
            audible_samples: 0,
            frames: 0,
            decoded: None,
            span: [None; 2],
        };
        let sample = pcmu_magnitude(marker.audio);
        loop {
            tokio::select! {
                biased;
                _ = time::sleep_until(cutoff) => break,
                _ = tick.tick() => {
                    self.packets.send(&self.datagram(marker, false)).map_err(|e|format!("current audio submission refused: {e}"))?;
                    if self.sequence % 2 == 1 {
                        self.packets.send(&self.datagram(marker, true)).map_err(|e|format!("current video submission refused: {e}"))?;
                    }
                    self.sequence += 1;
                },
                received = self.packets.receive() => {
                    let bytes = received.map_err(|e|format!("retained physical peer stopped: {e}"))?;
                    let packet = substrate::observe_rtp_datagram(&bytes).map_err(|e|format!("invalid received RTP: {e:?}"))?;
                    if packet.stream_local_id == self.incoming[0] {
                        let audio=substrate::unpack_rtp_datagram(&bytes).unwrap();
                        assert_eq!(audio.rtp.payload_type, 0);
                        assert_eq!(audio.rtp.payload.len(), 160);
                        // PCMU expands to real signed sample values. Neither
                        // silence, comfort noise nor a preceding stage can
                        // satisfy this narrow original producer marker.
                        let samples = audio.rtp.payload.iter().filter(|v|
                            (pcmu_magnitude(**v) - sample).abs() <= 400).count();
                        captured.audible_samples += samples;
                        if samples >= 80 {
                            captured.note(0);
                        }
                    } else if packet.stream_local_id == self.incoming[1] {
                        let native = connect_client::NativeVideoPacket::parse(
                            packet.rtp.packet().serialize().unwrap().to_vec(),
                        ).unwrap();
                        assert_eq!(native.payload_type, 96);
                        if let Some(frame) = self.assembler.push(&native).unwrap() {
                            if frame.timestamp_rtp >= minimum_video {
                                assert!(frame.keyframe);
                                assert_eq!(frame.encoded, VP8);
                                captured.frames += 1;
                                captured.decoded.get_or_insert(frame);
                                captured.note(1);
                            }
                        }
                    } else {
                        return Err(format!("undeclared captured handle {}", packet.stream_local_id));
                    }
                }
            }
        }
        if absent {
            if captured.audible_samples != 0 || captured.frames != 0 {
                return Err(format!(
                    "denied route emitted original media: {}/{}",
                    captured.audible_samples, captured.frames
                ));
            }
        } else if captured.audible_samples < 1_280 || captured.frames < 3 || !captured.sustained() {
            return Err(format!(
                "insufficient physical A/V for phase {} on SSRC {}: {} PCMU samples, {} VP8 frames, span={:?}",
                marker.phase, self.ssrc, captured.audible_samples, captured.frames, captured.span
            ));
        }
        if let Some(frame) = captured.decoded.as_ref() {
            let result = decoder::decode(frame, Instant::now() + Duration::from_secs(1)).await?;
            assert!(
                result.pid > 0 && !result.forced && result.pixels == 384 && result.luma_sum > 0
            );
        }
        eprintln!(
            "native-credential-refresh phase={} ssrc={} decoded_pcmu_samples={} genuine_vp8_frames={} absent={absent}",
            marker.phase, self.ssrc, captured.audible_samples, captured.frames
        );
        Ok(())
    }
}

fn stream_handle(message: &Envelope, stream: &str) -> u16 {
    find_handle(message, stream).unwrap_or_else(|| panic!("missing negotiated stream {stream}"))
}
fn find_handle(message: &Envelope, stream: &str) -> Option<u16> {
    let id = message.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["strm_id"] == stream)?["stream_local_id"]
        .as_u64()
        .unwrap();
    Some(u16::try_from(id).ok().filter(|id| *id != 0).unwrap())
}
fn pcmu_magnitude(encoded: u8) -> i32 {
    let v = !encoded;
    (((i32::from(v & 15) << 3) + 132) << ((v & 112) / 16)) - 132
}

async fn scene(
    f: &Fixture,
    owner: &CanonicalClientConfig,
    remote: &CanonicalClientConfig,
    prefix: &str,
    ids: [&str; 2],
    source_ssrc: u32,
) -> (String, Peer, Peer) {
    let mut local = CanonicalClient::open(owner.clone()).await.unwrap();
    let remote_client = CanonicalClient::open(remote.clone()).await.unwrap();
    let codecs = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let cid =
        session_with_acceptance_in(f, &mut local, prefix, "voice+video", codecs.clone(), codecs)
            .await;
    let session = format!("{prefix}-session");
    let mut first = Peer::open(f, owner, local, &cid, &session, ids[0], source_ssrc).await;
    let mut second = Peer::open(
        f,
        remote,
        remote_client,
        &cid,
        &session,
        ids[1],
        source_ssrc + 2,
    )
    .await;
    first.select(&cid, &session, ids[0], ids[1]).await;
    second.select(&cid, &session, ids[1], ids[0]).await;
    (cid, first, second)
}

type LogicalPort = (u64, String, String, u64, u64, String);

#[derive(Debug, PartialEq, Eq)]
struct Rotation {
    id: String,
    refresh: String,
    parent: String,
    state: String,
    started: bool,
    epoch: u64,
    previous_credential: String,
    credential: String,
    revision: u64,
    core_revision: Option<u64>,
}

fn open_receipt_reader(f: &Fixture) -> Connection {
    Connection::open_with_flags(&f.config.database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}
fn port(c: &Connection) -> LogicalPort {
    c.query_row(
        "SELECT c.generation,c.endpoint_id,c.participant_id,c.membership_epoch,json_extract(c.readiness_json,'$.stream_revision'),offer.runtime_connection_id
         FROM connections c JOIN connection_offers offer ON offer.connection_id=c.id WHERE c.id=?1",
        [CHANGING],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
    )
    .unwrap()
}
fn rotation(c: &Connection) -> Rotation {
    c.query_row(
        "SELECT b.id,b.refresh_id,b.parent_record_id,b.state,b.started,b.epoch,b.previous_credential_id,b.credential_id,b.stream_revision,b.core_credential_revision
         FROM native_media_credential_bindings b JOIN operations o ON o.record_id=b.parent_record_id
         WHERE o.connection_id=?1",
        [CHANGING],
        |r| {
            Ok(Rotation { id: r.get(0)?, refresh: r.get(1)?, parent: r.get(2)?,
                state: r.get(3)?, started: r.get(4)?, epoch: r.get(5)?, previous_credential: r.get(6)?,
                credential: r.get(7)?, revision: r.get(8)?, core_revision: r.get(9)? })
        },
    ).unwrap()
}
async fn fresh(
    local: &mut Route,
    remote: &mut Route,
    other_local: &mut Route,
    other_remote: &mut Route,
    marker: Marker,
    deny_local_subscription: bool,
) {
    let bounds = [
        remote.next_video_timestamp(),
        local.next_video_timestamp(),
        other_remote.next_video_timestamp(),
        other_local.next_video_timestamp(),
    ];
    let result = tokio::join!(
        local.observe(marker, bounds[0], deny_local_subscription),
        remote.observe(marker, bounds[1], false),
        other_local.observe(marker, bounds[2], false),
        other_remote.observe(marker, bounds[3], false),
    );
    for outcome in [result.0, result.1, result.2, result.3] {
        outcome.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_credential_rotation_keeps_exact_duplex_av_under_original_writer_and_sql()
{
    run(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_credential_rotation_reduces_only_the_current_subscription_right() {
    run(true).await;
}

async fn run(remove_subscription: bool) {
    let f = Fixture::with_native_stream_scope("ES256", 12).await;
    let result = AssertUnwindSafe(exercise(&f, remove_subscription))
        .catch_unwind()
        .await;
    let cleanup = f.server.shutdown().await;
    if let Err(failure) = result {
        eprintln!("credential refresh fixture shutdown {cleanup:?}");
        panic::resume_unwind(failure);
    }
    cleanup.unwrap();
}

async fn exercise(f: &Fixture, remove_subscription: bool) {
    let config = f.client.clone();
    let store = f.server.store.clone();
    let old = store.authenticate(&config.credential).unwrap();
    assert!(old.permits("stream.subscribe"));
    let mut scope = old.scope.clone();
    if remove_subscription {
        scope.operations.retain(|name| name != "stream.subscribe");
    }
    let next = store
        .issue(&old.identity_id, scope, old.expires_at)
        .unwrap();
    assert_eq!(
        store
            .authenticate(&next.token)
            .unwrap()
            .permits("stream.subscribe"),
        !remove_subscription
    );
    dtmf::bind_fixture_successor(f, &config, &next.id, "refresh-av-bind-successor");
    ready_endpoint(f).await;
    let av = || vec!["audio".into(), "video".into()];
    let remote = party_with_capabilities(f, &f.peer.identity_id, 151, true, av());
    let other = party_with_scope(f, &old.identity_id, 152, av(), old.scope.clone());
    let other_remote = party_with_capabilities(f, &f.peer.identity_id, 153, true, av());
    let (conversation, mut local, mut remote) = scene(
        f,
        &config,
        &remote,
        "refresh-av",
        [CHANGING, SIBLING],
        0x5236_0010,
    )
    .await;
    let (independent, mut other, mut other_remote) = scene(
        f,
        &other,
        &other_remote,
        "refresh-av-disjoint",
        [OTHER_OWNER, OTHER_REMOTE],
        0x5236_0100,
    )
    .await;
    assert_ne!(conversation, independent);
    wait_slots(f, 4).await;

    fresh(
        &mut local.route,
        &mut remote.route,
        &mut other.route,
        &mut other_remote.route,
        Marker {
            audio: 0xbd,
            phase: 1,
        },
        false,
    )
    .await;
    let reader = open_receipt_reader(f);
    let original = port(&reader);
    let writer_scope = AuthorityScope::conversation(&conversation, AuthorityMode::Write).unwrap();
    let pause = f
        .server
        .service
        .pause_canonical_native_credential_refresh_projection_for_test(CHANGING)
        .unwrap();
    let recorder_busy = f
        .server
        .service
        .pause_canonical_native_credential_refresh_applied_busy_for_test(CHANGING)
        .unwrap();
    let mut signing = local.client;
    let credential = next.token.clone();
    let refresh = tokio::spawn(async move {
        let result = signing.refresh_credential(credential).await;
        (signing, result)
    });

    let pending = AssertUnwindSafe(async {
        time::timeout(Duration::from_secs(3), pause.entered())
            .await
            .expect("actual Core credential cut");
        assert!(
            !refresh.is_finished(),
            "signed refresh settled before the held recorder"
        );
        let refusal = store
            .try_acquire_authority(std::slice::from_ref(&writer_scope))
            .unwrap_err();
        assert_eq!(
            refusal.code, "authority-busy",
            "actual original conversation Writer"
        );
        let (entered, held) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let sql_store = store.clone();
        let holder = tokio::task::spawn_blocking(move || {
            sql_store
                .with_exclusive_sql_held_for_test(|| {
                    entered.send(()).unwrap();
                    released
                        .recv_timeout(Duration::from_secs(4))
                        .expect("fixture SQL holder was not joined");
                })
                .unwrap();
        });
        let observation = AssertUnwindSafe(async {
            time::timeout(Duration::from_secs(1), held)
                .await
                .unwrap()
                .unwrap();
            assert!(
                store.try_primary_sql_read_for_test().is_err(),
                "actual Store SQL is held"
            );
            pause.release();
            time::timeout(Duration::from_secs(1), recorder_busy.entered())
                .await
                .expect("held SQLite actually refused the original Applied writer");
            let publisher = || {
                f.server.service.canonical_native_publisher_credential_epochs_for_test(CHANGING)
                    .unwrap()
            };
            assert_eq!(publisher(), (false, true),
                "actual Core media selection retired the old publisher and admitted the prepared successor");
            let pending = rotation(&reader);
            assert_eq!(
                (
                    &*pending.state,
                    pending.started,
                    pending.epoch,
                    pending.core_revision
                ),
                ("prepared", true, 1, None)
            );
            assert_eq!(
                (
                    &pending.previous_credential,
                    &pending.credential,
                    pending.revision
                ),
                (&old.credential_id, &next.id, original.4)
            );
            assert!(!pending.refresh.is_empty());
            assert_eq!(port(&reader), original);
            fresh(
                &mut local.route,
                &mut remote.route,
                &mut other.route,
                &mut other_remote.route,
                Marker {
                    audio: 0xb0,
                    phase: 2,
                },
                remove_subscription,
            )
            .await;
            assert!(
                store.try_primary_sql_read_for_test().is_err(),
                "SQL remained held through actual decoding"
            );
            assert!(
                !refresh.is_finished(),
                "media decoded before the original signed refresh result"
            );
            assert_eq!(
                store
                    .try_acquire_authority(std::slice::from_ref(&writer_scope))
                    .unwrap_err()
                    .code,
                "authority-busy",
                "the original conversation Writer remained held throughout both decoders"
            );
            assert_eq!(publisher(), (false, true), "fresh decoded media requires the exact successor epoch");
            assert_eq!(
                rotation(&reader),
                pending,
                "original recorder remained unapplied"
            );
            pending
        })
        .catch_unwind()
        .await;
        let _ = release.send(());
        if observation.is_err() {
            pause.release();
            recorder_busy.release();
        }
        let joined = holder.await;
        let recorded = observation.unwrap_or_else(|failure| panic::resume_unwind(failure));
        joined.unwrap();
        recorded
    })
    .catch_unwind()
    .await;
    pause.release();
    recorder_busy.release();
    let (signing, authentication) = refresh.await.unwrap();
    let mut pending = pending.unwrap_or_else(|failure| panic::resume_unwind(failure));
    time::timeout(Duration::from_secs(1), async {
        tokio::join!(pause.left(), recorder_busy.left())
    })
    .await
    .unwrap();
    assert_eq!(authentication.unwrap().identity_id, old.identity_id);
    pending.state = "applied".into();
    pending.core_revision = Some(2);
    assert_eq!(
        rotation(&reader),
        pending,
        "same original wire refresh and operation record once"
    );
    assert_eq!(
        reader
            .query_row(
                "SELECT count(*) FROM native_media_credential_bindings",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        1
    );
    assert_eq!(
        port(&reader),
        original,
        "same signed physical connection and selected A/V handles"
    );

    // A targeted real credential revoke denies this exact successor. Another
    // device for the same identity and a different Session remains live.
    let admin = store.authenticate(&f.admin).unwrap();
    store.revoke(&admin, &next.id).unwrap();
    wait_slots(f, 3).await;
    assert!(store.authenticate(&next.token).is_err());
    assert!(
        store.authenticate(&config.credential).is_ok(),
        "only exact successor credential was revoked"
    );
    let marker = Marker {
        audio: 0xa8,
        phase: 3,
    };
    // Try a fresh distinct sample from the retired physical owner through its
    // original SDK I/O. The server must refuse it even if Quinn can enqueue
    // before learning that the physical endpoint closed.
    let _ = local
        .route
        .packets
        .send(&local.route.datagram(marker, false));
    let _ = local
        .route
        .packets
        .send(&local.route.datagram(marker, true));
    let bounds = [
        local.route.next_video_timestamp(),
        other_remote.route.next_video_timestamp(),
        other.route.next_video_timestamp(),
    ];
    let remaining = tokio::join!(
        remote.route.observe(marker, bounds[0], true),
        other.route.observe(marker, bounds[1], false),
        other_remote.route.observe(marker, bounds[2], false),
    );
    for witness in [remaining.0, remaining.1, remaining.2] {
        witness.unwrap();
    }
    drop(local.route);
    let teardown = tokio::join!(
        signing.shutdown(),
        remote.client.shutdown(),
        other.client.shutdown(),
        other_remote.client.shutdown()
    );
    for closed in [teardown.0, teardown.1, teardown.2, teardown.3] {
        closed.unwrap();
    }
    wait_slots(f, 0).await;
}
