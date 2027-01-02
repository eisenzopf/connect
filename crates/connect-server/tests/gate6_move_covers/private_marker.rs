//! Copied unchanged from support/canonical_websocket_control/webrtc/replacement_av/private_marker.rs at b7a35efb, see call.rs.
use super::*;
use std::sync::{
    atomic::{AtomicU32, Ordering},
    Mutex,
};

pub(super) type Producer = (CancellationToken, tokio::task::JoinHandle<u64>);
#[derive(Clone, Copy, Debug)]
pub(super) enum MarkerColor {
    Red,
    Green,
    Blue,
    Black,
}
impl MarkerColor {
    fn matches(self, [red, green, blue]: [u64; 3]) -> bool {
        match self {
            Self::Red => red > 200 && green < 40 && blue < 40,
            // The pinned green.vp8 is dim green. Its independent RGB24
            // decode is [0, 128, 1], with room for small conversion rounding.
            Self::Green => red <= 4 && green.abs_diff(128) <= 4 && blue.abs_diff(1) <= 4,
            Self::Blue => blue > 200 && red < 40 && green < 40,
            Self::Black => red <= 4 && green <= 4 && blue <= 4,
        }
    }
}
pub(super) async fn decode(
    frame: MediaFrame,
    expected: &[u8],
    label: &str,
    dir: &Path,
    color: MarkerColor,
    cutoff: tokio::time::Instant,
) -> u64 {
    let packet = rvoip_rtp_core::packet::RtpPacket::parse(&frame.payload).unwrap();
    assert_eq!(&packet.payload[1..], expected);
    let (width, height) = match color {
        MarkerColor::Black => (640u16, 360u16),
        _ => (64, 64),
    };
    let mut ivf = Vec::from(&b"DKIF\x00\x00\x20\x00VP80"[..]);
    ivf.extend_from_slice(&width.to_le_bytes());
    ivf.extend_from_slice(&height.to_le_bytes());
    ivf.extend_from_slice(&90000u32.to_le_bytes());
    ivf.extend_from_slice(&1u32.to_le_bytes());
    ivf.extend_from_slice(&1u32.to_le_bytes());
    ivf.extend_from_slice(&0u32.to_le_bytes());
    ivf.extend_from_slice(&(expected.len() as u32).to_le_bytes());
    ivf.extend_from_slice(&u64::from(frame.timestamp_rtp).to_le_bytes());
    ivf.extend_from_slice(&packet.payload[1..]);
    let input = dir.join(format!("{label}.ivf"));
    let output = dir.join(format!("{label}.rgb"));
    std::fs::write(&input, ivf).unwrap();
    let stderr = std::fs::File::create(dir.join(format!("{label}-decode.log"))).unwrap();
    let mut child = tokio::process::Command::new(
        std::env::var("CONNECT_GATE6_FFMPEG").expect("explicit local decoder"),
    )
    .args([
        "-nostdin",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "ivf",
        "-c:v",
        "vp8",
        "-i",
    ])
    .arg(input)
    .args(["-frames:v", "1", "-f", "rawvideo", "-pix_fmt", "rgb24"])
    .arg(&output)
    .stdin(std::process::Stdio::null())
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::from(stderr))
    .kill_on_drop(true)
    .spawn()
    .unwrap();
    // This wait owns its cutoff; no enclosing timeout can drop the original
    // child before explicit kill+join. Forced decode always fails the test.
    let decode_until = cutoff.min(tokio::time::Instant::now() + Duration::from_secs(5));
    let status = match tokio::time::timeout_at(decode_until, child.wait()).await {
        Ok(status) => status.unwrap(),
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            panic!("decoder exceeded original bounded wait; original child killed and joined phase={label}");
        }
    };
    assert!(status.success());
    assert!(tokio::time::Instant::now() < decode_until);
    let pixels = std::fs::read(output).unwrap();
    let count = usize::from(width) * usize::from(height);
    assert_eq!(pixels.len(), count * 3);
    // The Rust receiver uses an offscreen RGBA surface. Paint the decoded
    // picture and check the visible pixels there before reporting a frame.
    let mut surface = vec![[0u8; 4]; count];
    for (dest, rgb) in surface.iter_mut().zip(pixels.chunks_exact(3)) {
        *dest = [rgb[0], rgb[1], rgb[2], 255];
    }
    assert!(surface.iter().all(|pixel| pixel[3] == 255));
    let mean = [0, 1, 2]
        .map(|i| surface.iter().map(|pixel| u64::from(pixel[i])).sum::<u64>() / count as u64);
    assert!(
        color.matches(mean),
        "expected {color:?} fixture {label}, actual marker pixels: {mean:?}"
    );
    assert!(tokio::time::Instant::now() < cutoff);
    1
}
