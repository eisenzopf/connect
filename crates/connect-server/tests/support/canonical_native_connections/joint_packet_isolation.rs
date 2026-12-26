//! Trace actual Store calls from each synchronous packet-policy invocation while
//! both native route writers, the projection worker, its SQL and signing are held.
use super::*;
use rvoip_uctp::substrate::unpack_rtp_datagram;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_selected_audio_video_cross_all_three_held_control_boundaries() {
    native_video_selection_case(true, false, true).await;
}

const KEYFRAME: &[u8] = include_bytes!("../../fixtures/gate6-vp8-black-640x360.vp8");

fn datagram(handle: u16, seq: u16, video: bool) -> Vec<u8> {
    let mut payload = if video {
        vec![0x10]
    } else {
        (0..160)
            .map(|n| if n % 16 < 8 { 0xb0 } else { 0x30 })
            .collect()
    };
    if video {
        payload.extend_from_slice(KEYFRAME);
    }
    rvoip_uctp::substrate::pack(&rvoip_uctp::substrate::MediaDatagram {
        flags: 0,
        stream_local_id: handle,
        seq: seq.into(),
        payload: {
            let mut bytes = vec![0x80, if video { 0x80 | 96 } else { 0 }];
            bytes.extend_from_slice(&seq.to_be_bytes());
            bytes.extend_from_slice(
                &(u32::from(seq) * if video { 3600 } else { 160 }).to_be_bytes(),
            );
            bytes.extend_from_slice(
                &(if video {
                    0x6476_7001u32
                } else {
                    0x4736_0001u32
                })
                .to_be_bytes(),
            );
            bytes.extend_from_slice(&payload);
            bytes.into()
        },
    })
    .to_vec()
}
fn count_packet(
    bytes: &[u8],
    handles: [u16; 2],
    assembler: &mut connect_client::VideoFrameAssembler,
) -> (u32, u32) {
    let packet = rvoip_uctp::substrate::observe_rtp_datagram(bytes).unwrap();
    if packet.stream_local_id == handles[0] {
        let audio = unpack_rtp_datagram(bytes).unwrap();
        assert_eq!(audio.rtp.payload_type, 0);
        assert_eq!(audio.rtp.payload.len(), 160);
        // Count the injected PCMU marker after the real audio mixer. Comfort
        // noise and synthesized silence cannot satisfy the observation.
        let marked_samples = audio
            .rtp
            .payload
            .iter()
            .filter(|u| {
                let v = !**u;
                let pcm = (((i32::from(v & 15) << 3) + 132) << (i32::from(v & 112) >> 4)) - 132;
                (900..7000).contains(&pcm)
            })
            .count();
        let marked = marked_samples >= 100;
        return (u32::from(marked), 0);
    }
    assert_eq!(packet.stream_local_id, handles[1]);
    let video =
        connect_client::NativeVideoPacket::parse(packet.rtp.packet().serialize().unwrap().to_vec())
            .unwrap();
    let Some(frame) = assembler.push(&video).unwrap() else {
        return (0, 0);
    };
    assert!(frame.keyframe);
    assert_eq!(frame.encoded.as_slice(), KEYFRAME);
    (0, 1)
}

// Called only from the blocking setup worker. Record refusals during
// acquisition so that a release just before waiting is still observed.
fn acquire_routes(
    until: tokio::time::Instant,
    mut attempt: impl FnMut() -> connect_protocol::Result<()>,
) -> connect_protocol::Result<()> {
    use rvoip_core::staged_streams::metadata_release;
    loop {
        let (result, busy) = metadata_release::recording(&mut attempt);
        match result {
            Err(e) if e.code == "authority-busy" && !busy.is_empty() => {
                assert!(
                    tokio::time::Instant::now() < until,
                    "route writer admission expired"
                );
                tokio::runtime::Handle::current().block_on(async {
                    tokio::time::timeout_at(until, busy.released())
                        .await
                        .expect("refused route writer did not release");
                });
            }
            other => return other,
        }
    }
}

pub(super) async fn run(
    f: &Fixture,
    clients: &mut [CanonicalClient],
    source_token: &str,
    sends: [u16; 2],
    receives: [u16; 2],
) {
    let origins = ["video-source", "video-target"].map(|logical| {
        f.server
            .store
            .held_origin_for_test("native-session", logical)
            .unwrap()
    });
    let conversation = origins[0].conversation_id().to_owned();
    assert_eq!(origins[1].conversation_id(), conversation);
    let ids = origins.map(|origin| origin.runtime_connection_id().to_owned());
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let publisher = store.authenticate(source_token).unwrap();
    assert_ne!(admin.identity_id, publisher.identity_id);
    assert_ne!(admin.identity_id, f.client.identity_id);
    let sign_read = connect_store::AuthorityScope::identity(
        &admin.identity_id,
        connect_store::AuthorityMode::Read,
    )
    .unwrap();
    let sign_write = connect_store::AuthorityScope::identity(
        &admin.identity_id,
        connect_store::AuthorityMode::Write,
    )
    .unwrap();
    let service = f.server.service.clone();
    let worker_store = store.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let task = tokio::task::spawn_blocking(move || {
        let route_ids = [ids[0].as_str(), ids[1].as_str()];
        // Verify the signed A/V pair through Core's selection and the installed
        // packet epochs before pausing the writers. This sends no RTP.
        let preflight = tokio::time::Instant::now() + Duration::from_secs(2);
        acquire_routes(preflight, || {
            service.with_native_registration_writers_for_test(route_ids, sends, receives, || ())
        })
        .expect("exact signed routes failed initial publication");
        assert_ne!(sends[0], sends[1]);
        let mut wrong_hold_entered = false;
        let wrong_route = acquire_routes(preflight, || {
            service.with_native_registration_writers_for_test(
                route_ids,
                [sends[1], sends[1]],
                receives,
                || wrong_hold_entered = true,
            )
        });
        assert_eq!(wrong_route.unwrap_err().code, "forbidden");
        assert!(!wrong_hold_entered);
        let watcher = worker_store
            .pause_media_authorization_watcher_for_test()
            .unwrap();
        watcher.wait_entered().unwrap();
        eprintln!("Joint exclusion: projection watcher acknowledged its pause");
        let writer = worker_store
            .acquire_authority(
                std::slice::from_ref(&sign_write),
                &connect_store::AuthorityWait::new(Duration::from_secs(2)),
            )
            .unwrap();
        assert!(worker_store
            .try_acquire_authority(std::slice::from_ref(&sign_read))
            .is_err());
        let route_write = connect_store::AuthorityScope::conversation(
            &conversation,
            connect_store::AuthorityMode::Write,
        )
        .unwrap();
        // A signaling write that also requests this live conversation cannot
        // reserve its first scope. It must leave both admitted routes intact.
        assert!(worker_store
            .try_acquire_authority(&[sign_write, route_write])
            .is_err());
        let mut entered = Some(entered);
        acquire_routes(until, || service
            .with_native_registration_writers_for_test(route_ids, sends, receives, || {
                worker_store
                    .with_projection_sql_held_for_test(|| {
                        assert!(watcher.is_paused());
                        assert!(worker_store
                            .authority_covers(&writer, std::slice::from_ref(&sign_read)));
                        eprintln!("Joint exclusion: both route writers, Store registration, signing writer and all SQL readers held");
                        entered.take().unwrap().send(()).unwrap();
                        let received = released.recv_timeout(std::time::Duration::from_secs(6));
                        assert!(watcher.is_paused());
                        assert!(worker_store
                            .authority_covers(&writer, std::slice::from_ref(&sign_read)));
                        received
                            .expect("joint media observation finished before the pause deadline");
                    })
                    .unwrap();
            }))
            .unwrap();
        watcher.release();
        watcher.wait_left().unwrap();
        drop(writer);
    });
    tokio::time::timeout_at(until, ready)
        .await
        .unwrap()
        .unwrap();
    let before = store.packet_policy_counts_for_test();
    let (source, target) = clients.split_at_mut(1);
    let mut assembler = connect_client::VideoFrameAssembler::default();
    // The joint scenario negotiates both streams without sending any RTP.
    // Confirm the first source datagram before sending media on either stream again.
    source[0]
        .send_native_media_datagram(&datagram(sends[1], 1, true))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let bytes = target[0].receive_native_media_datagram().await.unwrap();
            if count_packet(&bytes, receives, &mut assembler).1 == 1 {
                break;
            }
        }
    })
    .await
    .expect("first marked VP8 keyframe under simultaneous control exclusion");
    eprintln!("Joint exclusion: first VP8 keyframe reached the retained target");
    let sending = async {
        for i in 0..60u16 {
            source[0]
                .send_native_media_datagram(&datagram(sends[0], 18500 + i, false))
                .unwrap();
            if i % 2 == 0 {
                source[0]
                    .send_native_media_datagram(&datagram(sends[1], 2 + i / 2, true))
                    .unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receiving = async {
        let start = tokio::time::Instant::now();
        let end = start + Duration::from_millis(1650);
        let mut counts = [0u32; 2];
        let mut first = [None; 2];
        let mut last = [None; 2];
        let mut max_gap = [Duration::ZERO; 2];
        while let Ok(result) =
            tokio::time::timeout_at(end, target[0].receive_native_media_datagram()).await
        {
            let now = tokio::time::Instant::now();
            let bytes = result.expect("retained target receives while controls are held");
            let (audio, video) = count_packet(&bytes, receives, &mut assembler);
            for (i, count) in [audio, video].into_iter().enumerate() {
                if count > 0 {
                    counts[i] += count;
                    first[i].get_or_insert(now);
                    if let Some(previous) = last[i].replace(now) {
                        max_gap[i] = max_gap[i].max(now.duration_since(previous));
                    }
                }
            }
        }
        let spans = [0, 1].map(|i| {
            last[i]
                .zip(first[i])
                .map(|(b, a)| b.duration_since(a))
                .unwrap_or_default()
        });
        (counts, spans, max_gap)
    };
    let (_, ([audio, video], spans, gaps)) = tokio::join!(sending, receiving);
    eprintln!("Joint exclusion: marked audio={audio} VP8={video} spans={spans:?} max_gaps={gaps:?} callbacks={:?}", store.packet_policy_counts_for_test());
    assert!(
        audio >= 40 && video >= 22,
        "sustained marked audio and VP8 reached the recipient"
    );
    assert!(
        spans.into_iter().all(|s| s >= Duration::from_millis(950)),
        "both media remained live through the sending interval"
    );
    let after = store.packet_policy_counts_for_test();
    assert!(after.0 > before.0);
    assert_eq!(
        (after.1, after.2, after.3),
        (before.1, before.2, before.3),
        "packet-side enrollment or SQL projection"
    );
    assert!(!task.is_finished());
    release.send(()).unwrap();
    task.await.unwrap();
    store.revoke(&admin, &publisher.credential_id).unwrap();
    wait_slots(f, 1).await;
    assert!(store.authenticate(source_token).is_err());
    // Consume the finite batch already delivered by the successful sender.
    // Unmarked audio ticks on the still-live receiver are valid after retirement.
    let drained = tokio::time::Instant::now() + Duration::from_millis(200);
    while let Ok(Ok(_)) =
        tokio::time::timeout_at(drained, target[0].receive_native_media_datagram()).await
    {}
    let _ = source[0].send_native_media_datagram(&datagram(sends[0], 18560, false));
    let _ = source[0].send_native_media_datagram(&datagram(sends[1], 32, true));
    let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
    while let Ok(result) =
        tokio::time::timeout_at(deadline, target[0].receive_native_media_datagram()).await
    {
        let bytes = result.expect("retained target survives publisher revocation");
        let packet = rvoip_uctp::substrate::observe_rtp_datagram(&bytes).unwrap();
        assert_ne!(
            packet.stream_local_id, receives[1],
            "revoked video reached the retained target"
        );
        assert_eq!(
            count_packet(&bytes, receives, &mut assembler).0,
            0,
            "revoked marked audio reached the retained target"
        );
    }
    println!("G6_JOINT_PACKET_ISOLATION first_vp8=1 audio={audio} vp8={video} callbacks={} packet_registrations=0 packet_sql=0 packet_projections=0 source_revoked=true audio_gap_ms={} video_gap_ms={}",after.0-before.0, gaps[0].as_millis(), gaps[1].as_millis());
}
