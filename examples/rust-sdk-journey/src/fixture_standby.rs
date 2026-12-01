//! Fixture process admission only. No SDK, configuration or codec is opened here.
use super::*;
use nix::poll::{poll, PollFd, PollFlags, PollTimeout};
use std::io::Read;
use std::os::fd::AsFd;
use tokio::io::AsyncReadExt;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bootstrap {
    format: String,
    nonce: String,
    input_path: PathBuf,
    ready_path: PathBuf,
    activation_timeout_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Activation {
    command: String,
    nonce: String,
    input_path: Option<PathBuf>,
}

async fn read_private(path: &std::path::Path) -> Result<Vec<u8>> {
    let info = tokio::fs::symlink_metadata(path).await?;
    if !info.is_file() || info.len() == 0 || info.len() > 4096 {
        return Err("fixture bootstrap exceeds private file bounds".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if info.permissions().mode() & 0o077 != 0 {
            return Err("fixture bootstrap is not private".into());
        }
    }
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(4097)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > 4096 {
        return Err("fixture bootstrap exceeds read bound".into());
    }
    Ok(bytes)
}

pub(super) async fn wait(path: PathBuf) -> Result<Option<PathBuf>> {
    let bootstrap: Bootstrap = serde_json::from_slice(&read_private(&path).await?)?;
    if bootstrap.format != "connect/physical-peer-standby/1"
        || bootstrap.nonce.len() != 36
        || !bootstrap
            .nonce
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || b == b'-')
        || !bootstrap.input_path.is_absolute()
        || !bootstrap.ready_path.is_absolute()
        || !(1..=120_000).contains(&bootstrap.activation_timeout_ms)
    {
        return Err("invalid bounded fixture bootstrap".into());
    }
    let cutoff = std::time::Instant::now() + Duration::from_millis(bootstrap.activation_timeout_ms);
    replacement_peer::publish_fixture_marker(
        &bootstrap.ready_path,
        &json!({
            "format":"connect/physical-peer-application-entry/1", "nonce":bootstrap.nonce,
            "pid":std::process::id(), "input_path":bootstrap.input_path,
            "sdk_opened":false, "codec_opened":false,
        }),
    )
    .await?;
    // One bounded line on this exact parent's private pipe. EOF cancels the
    // dormant process; no activation can be reconstructed after its owner dies.
    let mut line = Vec::new();
    let stdin = std::io::stdin();
    let mut reader = std::fs::File::from(stdin.as_fd().try_clone_to_owned()?);
    loop {
        let remaining = cutoff
            .checked_duration_since(std::time::Instant::now())
            .ok_or("fixture activation deadline")?;
        let mut descriptors = [PollFd::new(reader.as_fd(), PollFlags::POLLIN)];
        match poll(
            &mut descriptors,
            PollTimeout::try_from(remaining.as_millis().max(1))?,
        ) {
            Ok(0) => continue,
            Ok(_) => {}
            Err(nix::errno::Errno::EINTR) => continue,
            Err(error) => return Err(error.into()),
        }
        let mut byte = [0];
        match reader.read(&mut byte) {
            Ok(0) if line.is_empty() => return Ok(None),
            Ok(0) => return Err("fixture activation ended before its complete line".into()),
            Ok(_) => line.push(byte[0]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
        if line.len() > 4096 {
            return Err("fixture activation exceeds one bounded line".into());
        }
        if byte[0] == b'\n' {
            break;
        }
    }
    let activation: Activation = serde_json::from_slice(&line)?;
    if activation.nonce != bootstrap.nonce {
        return Err("fixture activation changed owner".into());
    }
    match (activation.command.as_str(), activation.input_path) {
        ("cancel", None) => Ok(None),
        ("activate", Some(input)) if input == bootstrap.input_path => Ok(Some(input)),
        _ => Err("fixture activation changed original input".into()),
    }
}
