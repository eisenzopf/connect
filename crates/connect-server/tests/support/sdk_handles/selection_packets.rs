//! Shared send, receive and absence observations on real SDK streams.
use super::{media, options, sdk, Duration, NonEmpty, RequestOptions};
use sdk::{Direction, Medium};
pub(crate) fn stream(
    id: &str,
    kind: Medium,
    direction: Direction,
    codec: &str,
) -> sdk::OfferedStream {
    sdk::OfferedStream {
        id: id.parse().unwrap(),
        kind,
        direction,
        codecs: NonEmpty {
            first: codec.into(),
            rest: vec![],
        },
    }
}
pub(crate) fn revision(n: u64) -> sdk::StreamRevision {
    sdk::StreamRevision::try_from(n).unwrap()
}
pub(crate) async fn send(a: sdk::Stream, v: sdk::Stream, epoch: u16, clock: tokio::time::Instant) {
    for i in 0..100u16 {
        let pcmu = (0..160)
            .map(|n| if n % 16 < 8 { 0x80 } else { 0 })
            .collect::<Vec<_>>();
        a.send_rtp(
            sdk::RtpPacket::new(
                u32::from(epoch) + u32::from(i),
                media::rtp(
                    0,
                    epoch + i,
                    (clock.elapsed().as_micros() * 8 / 1000) as u32,
                    0x73656101,
                    false,
                    &pcmu,
                ),
            )
            .unwrap(),
            options(),
        )
        .await
        .unwrap();
        if i % 5 == 0 {
            let mut payload = vec![0x10];
            payload.extend_from_slice(media::VP8);
            v.send_rtp(
                sdk::RtpPacket::new(
                    u32::from(epoch / 5) + u32::from(i / 5),
                    media::rtp(
                        96,
                        epoch / 5 + i / 5,
                        (clock.elapsed().as_micros() * 90 / 1000) as u32,
                        0x73657601,
                        true,
                        &payload,
                    ),
                )
                .unwrap(),
                options(),
            )
            .await
            .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
pub(crate) async fn receive(
    audio: sdk::Stream,
    video: sdk::Stream,
    want_video: bool,
) -> (Vec<u8>, Option<Vec<u8>>) {
    let audio_read = async move {
        let mut out = vec![];
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        while out.len() < 1600 {
            let wait = RequestOptions::new(
                until
                    .saturating_duration_since(tokio::time::Instant::now())
                    .max(Duration::from_millis(1)),
            )
            .unwrap();
            match audio.receive_packet(wait).await.unwrap() {
                sdk::MediaPacket::Rtp(p) => {
                    assert_eq!(p.header().payload_type, 0);
                    out.extend_from_slice(p.payload());
                }
                sdk::MediaPacket::Gap { .. } => (),
                _ => (),
            }
        }
        out
    };
    let video_read = async move {
        if !want_video {
            let wait = RequestOptions::new(Duration::from_millis(450)).unwrap();
            assert!(
                matches!(video.receive_packet(wait).await,Err(e) if e.kind==sdk::ErrorKind::Deadline),
                "unsubscribed video must remain absent while source sends"
            );
            return None;
        }
        let mut assembler = connect_client::VideoFrameAssembler::default();
        loop {
            match video.receive_packet(options()).await.unwrap() {
                sdk::MediaPacket::Rtp(p) => {
                    let frame =
                        connect_client::NativeVideoPacket::parse(p.bytes().to_vec()).unwrap();
                    if let Some(frame) = assembler.push(&frame).unwrap() {
                        assert!(frame.keyframe);
                        assert_eq!(frame.encoded, media::VP8);
                        return Some(frame.encoded);
                    }
                }
                sdk::MediaPacket::Gap { .. } => (),
                _ => (),
            }
        }
    };
    let (a, v) = tokio::join!(audio_read, video_read);
    (a, v)
}
pub(crate) async fn drain(s: &sdk::Stream) {
    for _ in 0..40 {
        if matches!(s.receive_packet(RequestOptions::new(Duration::from_millis(25)).unwrap()).await,Err(e) if e.kind==sdk::ErrorKind::Deadline)
        {
            return;
        }
    }
    // The mixer may continue sending silence; bound discard work independently.
}
pub(crate) async fn audio_only(
    source: sdk::Stream,
    target: sdk::Stream,
    epoch: u16,
    clock: tokio::time::Instant,
    directory: &std::path::Path,
) {
    let sending = async move {
        for i in 0..50u16 {
            let payload = (0..160)
                .map(|n| if n % 16 < 8 { 0x80 } else { 0 })
                .collect::<Vec<_>>();
            source
                .send_rtp(
                    sdk::RtpPacket::new(
                        u32::from(epoch + i),
                        media::rtp(
                            0,
                            epoch + i,
                            (clock.elapsed().as_micros() * 8 / 1000) as u32,
                            0x73656101,
                            false,
                            &payload,
                        ),
                    )
                    .unwrap(),
                    options(),
                )
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receiving = async move {
        let mut bytes = vec![];
        while bytes.len() < 1600 {
            if let sdk::MediaPacket::Rtp(packet) = target.receive_packet(options()).await.unwrap() {
                bytes.extend_from_slice(packet.payload());
            }
        }
        bytes
    };
    let (_, bytes) = tokio::join!(sending, receiving);
    media::decoded_audio(directory, &bytes);
}
