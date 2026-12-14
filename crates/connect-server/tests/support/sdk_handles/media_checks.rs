//! RTP packet builder and independent FFmpeg decode checks for signed SDK fixtures.
pub(crate) const VP8: &[u8] = include_bytes!("../../fixtures/gate6-vp8-black-640x360.vp8");
pub(crate) fn rtp(
    pt: u8,
    sequence: u16,
    timestamp: u32,
    ssrc: u32,
    marker: bool,
    payload: &[u8],
) -> Vec<u8> {
    let mut bytes = vec![0x80, pt | if marker { 0x80 } else { 0 }];
    bytes.extend_from_slice(&sequence.to_be_bytes());
    bytes.extend_from_slice(&timestamp.to_be_bytes());
    bytes.extend_from_slice(&ssrc.to_be_bytes());
    bytes.extend_from_slice(payload);
    bytes
}
pub(crate) fn decoded_audio(directory: &std::path::Path, encoded: &[u8]) -> usize {
    let path = directory.join("sdk-received.mulaw");
    std::fs::write(&path, encoded).unwrap();
    let output = std::process::Command::new("ffmpeg")
        .args([
            "-v", "error", "-f", "mulaw", "-ar", "8000", "-ac", "1", "-i",
        ])
        .arg(path)
        .args(["-f", "s16le", "pipe:1"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout.len(), encoded.len() * 2);
    let loud = output
        .stdout
        .chunks_exact(2)
        .filter(|b| i16::from_le_bytes([b[0], b[1]]).unsigned_abs() > 500)
        .count();
    assert!(loud > 500);
    loud
}
pub(crate) fn decoded_video(directory: &std::path::Path, encoded: &[u8]) -> usize {
    let mut ivf = b"DKIF".to_vec();
    ivf.extend_from_slice(&0u16.to_le_bytes());
    ivf.extend_from_slice(&32u16.to_le_bytes());
    ivf.extend_from_slice(b"VP80");
    ivf.extend_from_slice(&640u16.to_le_bytes());
    ivf.extend_from_slice(&360u16.to_le_bytes());
    for value in [10u32, 1, 1, 0] {
        ivf.extend_from_slice(&value.to_le_bytes());
    }
    ivf.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
    ivf.extend_from_slice(&0u64.to_le_bytes());
    ivf.extend_from_slice(encoded);
    let path = directory.join("sdk-received.ivf");
    std::fs::write(&path, ivf).unwrap();
    let output = std::process::Command::new("ffmpeg")
        .args(["-v", "error", "-f", "ivf", "-i"])
        .arg(path)
        .args([
            "-frames:v",
            "1",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "rgb24",
            "pipe:1",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout.len(), 640 * 360 * 3);
    assert!(output.stdout.iter().all(|p| *p < 8));
    output.stdout.len()
}
