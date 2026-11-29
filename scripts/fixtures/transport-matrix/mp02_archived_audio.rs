// Offline controls replay closed capture input through the ordinary admitted Core path.
use super::*;
use rvoip_media_core::{codec::factory::CodecFactory, AudioFrame};

fn opus() -> MediaFormat {
    MediaFormat::Encoded {
        name: "opus".into(),
        clock_rate_hz: 48000,
        channels: 1,
        fmtp: None,
    }
}
fn rows(filename: &str) -> Vec<Vec<String>> {
    let p = std::path::PathBuf::from(
        std::env::var_os("CONNECT_MP02_CAPTURE_DIR").expect("capture directory"),
    )
    .join(filename);
    std::fs::read_to_string(p)
        .unwrap()
        .lines()
        .map(|line| line.split_ascii_whitespace().map(str::to_owned).collect())
        .collect()
}
fn tick(s: &Scene) {
    let now = Instant::now();
    s.mixer.observe_audio_tick_for_test(now, now);
    s.mixer.tick_media();
}
fn clock_frame(
    port: &AdapterMediaPort,
    stamp: u32,
    ssrc: u128,
    first: u32,
    payload: Vec<u8>,
) -> MediaFrame {
    MediaFrame {
        stream_id: port.binding().transport_id.clone(),
        kind: StreamKind::Audio,
        payload: payload.into(),
        timestamp_rtp: stamp,
        source_clock: Some(source_clock(
            ssrc,
            48000,
            first,
            200u64 << 32,
            Arc::new(AtomicBool::new(true)),
        )),
        captured_at: chrono::Utc::now(),
        payload_type: Some(111),
    }
}

#[tokio::test]
async fn firefox_c214_source_headers_cross_contended_core_and_keep_the_retained_receiver_clock() {
    let s = Scene::new(
        &[
            ("old", "alice", opus(), 111),
            ("new", "carol", opus(), 111),
            ("listener", "bob", opus(), 111),
        ],
        48000,
    )
    .await;
    for i in 0..3 {
        s.bind(i, i != 2).await;
    }
    let mut listener = s.port(2).take_egress().unwrap();
    let senders = [s.port(0), s.port(1)];
    let mut encoders = vec![
        CodecFactory::create_codec(111, Some(48000), Some(1)).unwrap(),
        CodecFactory::create_codec(111, Some(48000), Some(1)).unwrap(),
    ];
    let mut dec = CodecFactory::create_codec(111, Some(48000), Some(1)).unwrap();
    let _controllers = s
        .controllers
        .iter()
        .map(|controller| controller.state.lock().unwrap())
        .collect::<Vec<_>>();
    let _ports = senders
        .iter()
        .map(|p| p.0.state.lock().unwrap())
        .collect::<Vec<_>>();
    let mut last_rtp: Option<u32> = None;
    let mut counts = [0, 0];
    let mut previous_sequence = [None, None];
    let mut next_timestamp = [None, None];
    let mut last_origin = None;
    for parts in rows("firefox-captured-headers.txt") {
        let n: Vec<u32> = parts.iter().map(|x| x.parse().unwrap()).collect();
        let (origin, ssrc, seq, rtp, first) = (n[0] as usize, n[1], n[2], n[3], n[4]);
        if let Some(old) = previous_sequence[origin] {
            assert_eq!(seq, (old + 1) & 65535);
        }
        if let Some(next) = next_timestamp[origin] {
            assert_eq!(rtp, next);
        }
        previous_sequence[origin] = Some(seq);
        next_timestamp[origin] = Some(rtp.wrapping_add(960));
        let ordinal = counts.iter().sum::<u32>();
        let pcm = (0..960)
            .map(|i| {
                (9000.0
                    * (std::f64::consts::TAU * 440.0 * (ordinal * 960 + i) as f64 / 48000.0).sin())
                    as i16
            })
            .collect();
        let encoded = encoders[origin]
            .encode(&AudioFrame {
                samples: pcm,
                sample_rate: 48000,
                channels: 1,
                duration: Duration::from_millis(20),
                timestamp: rtp,
            })
            .unwrap();
        senders[origin]
            .try_publish(&clock_frame(
                &senders[origin],
                rtp,
                ssrc.into(),
                first,
                encoded,
            ))
            .unwrap();
        tick(&s);
        let f = mixed_frame(
            listener
                .try_recv()
                .expect("admitted source did not reach incumbent"),
        )
        .await;
        let clock = f.source_clock.as_ref().unwrap();
        assert!(clock.supported && (clock.is_current)());
        assert_eq!(clock.source_id, u128::from(ssrc));
        let elapsed = u64::from(rtp.wrapping_sub(first) / 48);
        same_ntp(
            clock.anchor.unwrap().ntp_time,
            ntp_ms(200u64 << 32, elapsed),
        );
        if let Some(previous) = last_rtp {
            assert_eq!(
                f.timestamp_rtp.wrapping_sub(previous),
                960,
                "receiver skipped an audio position"
            );
        }
        let samples = dec.decode(&f.payload).unwrap().samples;
        assert_eq!(samples.len(), 960);
        assert!(
            samples.iter().any(|s| s.unsigned_abs() > 200),
            "silent programme"
        );
        assert!(listener.try_recv().is_err(), "duplicate receiver output");
        if last_origin.is_some_and(|o| o != origin) {
            println!(
                "physical source changed at receiver RTP {}",
                f.timestamp_rtp
            );
        }
        last_origin = Some(origin);
        counts[origin] += 1;
        last_rtp = Some(f.timestamp_rtp);
    }
    assert!(counts.iter().all(|n| *n > 3));
    println!("exact source-header positions through admitted mixer: {counts:?}");
}

#[tokio::test]
async fn chromium_saved_original_opus_decodes_through_the_held_core_with_exact_pcm() {
    let s = Scene::new(
        &[
            ("source", "alice", opus(), 111),
            ("listener", "bob", opus(), 111),
        ],
        48000,
    )
    .await;
    s.bind(0, true).await;
    s.bind(1, false).await;
    let source = s.port(0);
    let mut listener = s.port(1).take_egress().unwrap();
    let mut control = CodecFactory::create_codec(111, Some(48000), Some(1)).unwrap();
    use rvoip_media_core::codec::audio::{AudioCodec, OpusApplication, OpusCodec, OpusConfig};
    let mut encoder = OpusCodec::new(
        rvoip_media_core::types::SampleRate::Rate48000,
        1,
        OpusConfig {
            application: OpusApplication::RestrictedLowDelay,
            bitrate: 32_000,
            ..OpusConfig::default()
        },
    )
    .unwrap()
    .with_independent_first_packet()
    .unwrap();
    let mut decoder = CodecFactory::create_codec(111, Some(48000), Some(1)).unwrap();
    let mut independent = CodecFactory::create_codec(111, Some(48000), Some(1)).unwrap();
    let _model = s.controllers[0].state.lock().unwrap();
    let _physical = source.0.state.lock().unwrap();
    let mut archive = Vec::<u8>::new();
    let mut first = None;
    let mut previous: Option<(u32, u32)> = None;
    let mut count = 0;
    for v in rows("chrome-archived-payloads.txt") {
        let ssrc = v[0].parse::<u128>().unwrap();
        let seq = v[1].parse::<u32>().unwrap();
        let stamp = v[2].parse::<u32>().unwrap();
        let encoded = v[3]
            .as_bytes()
            .chunks_exact(2)
            .map(|s| u8::from_str_radix(std::str::from_utf8(s).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        let canonical_pcm = control.decode(&encoded).unwrap().samples;
        source
            .try_publish(&clock_frame(
                &source,
                stamp,
                ssrc,
                *first.get_or_insert(stamp),
                encoded,
            ))
            .unwrap();
        tick(&s);
        let f = mixed_frame(
            listener
                .try_recv()
                .expect("missing original Opus at receiver"),
        )
        .await;
        let clock = f.source_clock.as_ref().unwrap();
        assert_eq!(clock.source_id, ssrc);
        assert!(clock.supported && (clock.is_current)());
        if let Some((last_source, last_target)) = previous {
            let source_step = stamp.wrapping_sub(last_source);
            assert_eq!(
                f.timestamp_rtp.wrapping_sub(last_target),
                source_step,
                "Core added or removed an incoming RTP time gap at captured packet {seq}"
            );
            if source_step != 960 {
                println!("archived source clock step of {source_step} samples at sequence {seq}");
            }
        }
        previous = Some((stamp, f.timestamp_rtp));
        let ref_bytes = encoder
            .encode(&AudioFrame {
                samples: canonical_pcm.clone(),
                sample_rate: 48000,
                channels: 1,
                duration: Duration::from_millis(20),
                timestamp: f.timestamp_rtp,
            })
            .unwrap();
        let actual = decoder.decode(&f.payload).unwrap().samples;
        let expected = independent.decode(&ref_bytes).unwrap().samples;
        assert!(actual==expected,"post-mix PCM differs from the independently configured reference at archived packet {seq}");
        if (870..=876).contains(&seq) {
            for sample in canonical_pcm {
                archive.extend_from_slice(&sample.to_le_bytes());
            }
        }
        assert!(listener.try_recv().is_err());
        count += 1;
    }
    assert_eq!(count, 876);
    assert_eq!(archive.len(), 7 * 960 * 2);
    std::fs::write(
        std::path::PathBuf::from(std::env::var_os("CONNECT_MP02_CAPTURE_DIR").unwrap())
            .join("replayed-historical-opus.pcm"),
        archive,
    )
    .unwrap();
    println!("876 exact writer payloads, warm decoder state, receiver clock positions and 840960 post-mix decoded samples verified");
}
