//! Explicit credential and trust maintenance; normal initialization never rotates.
use super::init::{private_directory, private_replace, private_write};
use crate::{config::ServerConfig, installation::InstallationLock, tls};
use anyhow::Result;
use connect_client::ClientConfig;
use connect_store::{Scope, Store};
use std::path::Path;

/// Add task ownership and delegation to an explicitly issued local credential.
/// Communication rights and recipients are unchanged; this grants no admin scope.
pub fn with_task_management(mut scope: Scope) -> Scope {
    scope.operations.extend(
        [
            "task_create",
            "task_get",
            "task_cancel",
            "task_transition",
            "task_replies",
            "task_assign_reply",
            "task_consume_reply",
            "task_invoke",
            "task_inbox",
            "task_wait",
            "task_recall",
            "task_effect_get",
            "task_claim",
            "task_claim_get",
            "task_release_claim",
            "task_grant",
        ]
        .map(str::to_string),
    );
    scope
}

pub fn rotate_tls(server_path: &Path, operator_path: &Path) -> Result<()> {
    rotate_tls_and_reload(server_path, operator_path, None)
}

/// `reload` is the process ID of the running `connect serve` of this
/// installation. It is told to use the new pair as soon as it is in place.
pub fn rotate_tls_and_reload(
    server_path: &Path,
    operator_path: &Path,
    reload: Option<u32>,
) -> Result<()> {
    if let Ok(server) = crate::canonical::CanonicalServerConfig::load(server_path) {
        return rotate_current_tls(operator_path, server, reload);
    }
    anyhow::ensure!(
        reload.is_none(),
        "--reload-pid needs an installation of the current server"
    );
    let mut server = ServerConfig::load(server_path)?;
    let _lock = InstallationLock::acquire(&server.database)?;
    let operator = ClientConfig::load(operator_path)?;
    Store::authorize_recovery(&server.database, &operator.credential)?;
    let parent = server_path.parent().unwrap_or(Path::new("."));
    let name = format!("tls-{}", uuid::Uuid::new_v4());
    let directory = parent.join(&name);
    private_directory(&directory)?;
    let generated = tls::generate_local_certificate()?;
    private_write(
        &directory.join("certificate.der"),
        generated.cert.der().as_ref(),
    )?;
    private_write(
        &directory.join("private-key.der"),
        &generated.signing_key.serialize_der(),
    )?;
    server.certificate = Path::new(&name).join("certificate.der");
    server.private_key = Path::new(&name).join("private-key.der");
    server.database = server.database.canonicalize()?;
    // Switching the server's pair is one atomic config replacement. If client
    // config refresh is interrupted, old trust fails closed until refreshed.
    private_replace(server_path, toml::to_string_pretty(&server)?.as_bytes())?;
    let certificate = directory.join("certificate.der").canonicalize()?;
    let mut clients = vec![
        operator_path.to_path_buf(),
        parent.join("reviews.toml"),
        parent.join("agent.toml"),
        parent.join("outside.toml"),
    ];
    clients.sort();
    clients.dedup();
    for path in clients.into_iter().filter(|p| p.is_file()) {
        let mut config = ClientConfig::load(&path)?;
        config.trust_certificate = certificate.clone();
        private_replace(&path, toml::to_string_pretty(&config)?.as_bytes())?;
    }
    println!(
        "TLS rotated; local demo trust refreshed. Other clients must explicitly trust: {}",
        certificate.display()
    );
    Ok(())
}

/// Renew the TLS pair of an installation made by today's `connect init` or
/// `connect setup init`. The new pair takes the place of the old one at the
/// configured paths, so every client file that trusts the certificate at that
/// path trusts the new one, and the server file does not change.
///
/// A running server holds the old pair in memory. So that no client is left
/// trusting a certificate that the server does not present yet, a running
/// server is renewed only together with its reload: the caller names its
/// process, which gets SIGHUP once the pair is in place. The reload cuts no
/// connection.
fn rotate_current_tls(
    operator_path: &Path,
    server: crate::canonical::CanonicalServerConfig,
    reload: Option<u32>,
) -> Result<()> {
    use anyhow::Context;
    use connect_client::canonical::CanonicalClientConfig;
    server.require_durable_database()?;
    let operator = CanonicalClientConfig::load(operator_path)
        .context("TLS rotation needs the operator's current client file")?;
    Store::authorize_recovery(&server.database, &operator.credential)?;
    let stopped = InstallationLock::acquire(&server.database);
    match (&stopped, reload) {
        (Ok(_), Some(_)) => anyhow::bail!(
            "No server of this installation is running; rotate without --reload-pid and start it"
        ),
        (Err(_), None) => anyhow::bail!(
            "The server of this installation is running. Give its process ID with --reload-pid so that it uses the new pair at once, or stop it first. Nothing was changed"
        ),
        (Err(_), Some(process)) => require_this_installations_server(process, &server.database)?,
        (Ok(_), None) => {}
    }
    restore_interrupted(&server.certificate, &server.private_key)?;
    let generated = tls::generate_local_certificate()?;
    replace_pair(
        &server.certificate,
        &server.private_key,
        generated.cert.der().as_ref(),
        &generated.signing_key.serialize_der(),
    )?;
    let told = match reload {
        Some(process) => {
            // The number may have passed to another process meanwhile.
            require_this_installations_server(process, &server.database).context(
                "The new pair is in place at the configured paths, but the server's process changed before it could be told. Nothing was put back; restart the server",
            )?;
            signal_reload(process)?;
            // The operator's file names the server's address and trusts the
            // certificate file that was just replaced.
            anyhow::ensure!(
                operator.endpoint.port() != 0 && reload_took(CanonicalClientConfig::load(operator_path)?),
                "The new pair is in place at the configured paths and process {process} was sent SIGHUP, but the server at {} does not present the new certificate. Nothing was put back. Look for the refused reload in the server's log, or restart the server",
                operator.endpoint
            );
            format!("Process {process} was told to use it (SIGHUP) and now presents the new certificate; no connection was cut.")
        }
        None => "The server uses it from its next start.".into(),
    };
    println!(
        "TLS rotated at the configured paths. {told} Client files that trust the certificate file of this installation need no change. A copy of the certificate on another machine or in another directory must be replaced with: {}",
        server.certificate.display()
    );
    Ok(())
}

/// A number is never signalled on trust. The process must be this very
/// program (the same file, not only the same name), running `serve`, and it
/// must hold the lock of this installation's database. Refused by name
/// otherwise, before anything changes.
#[cfg(not(unix))]
fn require_this_installations_server(_process: u32, _database: &Path) -> Result<()> {
    anyhow::bail!("Stop the server, rotate without --reload-pid and start it. Nothing was changed")
}
#[cfg(unix)]
fn require_this_installations_server(process: u32, database: &Path) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let root = std::path::PathBuf::from(format!("/proc/{process}"));
    anyhow::ensure!(
        Path::new("/proc/self/exe").exists() && Path::new("/proc/locks").exists(),
        "This system cannot show which process serves the installation; stop the server, rotate without --reload-pid and start it. Nothing was changed"
    );
    let theirs = std::fs::read_link(root.join("exe"))
        .map_err(|_| anyhow::anyhow!("No process {process} is running. Nothing was changed"))?;
    anyhow::ensure!(
        theirs == std::fs::read_link("/proc/self/exe")?,
        "Process {process} is not this connect program ({}). Nothing was changed",
        theirs.display()
    );
    let command = std::fs::read(root.join("cmdline"))?;
    anyhow::ensure!(
        command.split(|byte| *byte == 0).nth(1) == Some(b"serve".as_slice()),
        "Process {process} is not `connect serve`. Nothing was changed"
    );
    let directory = database
        .canonicalize()?
        .parent()
        .map(Path::to_owned)
        .unwrap_or_default();
    let locks = std::fs::read_to_string("/proc/locks")?;
    let mut holds = false;
    for entry in std::fs::read_dir(root.join("fd"))? {
        let Ok(target) = std::fs::read_link(entry?.path()) else {
            continue;
        };
        let name = target
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        if target.parent() != Some(directory.as_path())
            || !name.starts_with(".connect-runtime-")
            || !name.ends_with(".lock")
        {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&target) else {
            continue;
        };
        // "1: FLOCK  ADVISORY  WRITE 4242 fd:01:1234567 0 EOF"
        holds |= locks.lines().any(|line| {
            let words: Vec<&str> = line.split_whitespace().collect();
            words.get(1) == Some(&"FLOCK")
                && words.get(3) == Some(&"WRITE")
                && words.get(4) == Some(&process.to_string().as_str())
                && words
                    .get(5)
                    .and_then(|place| place.rsplit(':').next())
                    .is_some_and(|inode| inode == meta.ino().to_string())
        });
    }
    anyhow::ensure!(
        holds,
        "Process {process} does not serve this installation. Nothing was changed"
    );
    Ok(())
}

/// One new connection with the operator's own file, which now trusts only
/// the new certificate: it succeeds only when the server presents it.
fn reload_took(operator: connect_client::canonical::CanonicalClientConfig) -> bool {
    std::thread::spawn(move || {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return false;
        };
        runtime.block_on(async {
            let attempts = async {
                loop {
                    if let Ok(mut client) =
                        connect_client::canonical::CanonicalClient::open(operator.clone()).await
                    {
                        client.close();
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
            };
            tokio::time::timeout(std::time::Duration::from_secs(5), attempts)
                .await
                .is_ok()
        })
    })
    .join()
    .unwrap_or(false)
}

#[cfg(unix)]
fn signal_reload(process: u32) -> Result<()> {
    use anyhow::Context;
    let process = i32::try_from(process)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .context("Invalid process ID")?;
    rustix::process::kill_process(process, rustix::process::Signal::HUP)
        .context("The new pair is in place but the server could not be told; send it SIGHUP")?;
    Ok(())
}
#[cfg(not(unix))]
fn signal_reload(_process: u32) -> Result<()> {
    anyhow::bail!("The new pair is in place; restart the server to use it")
}

fn beside(path: &Path, mark: &str) -> std::path::PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(mark);
    path.with_file_name(name)
}

/// A rotation that was killed before it finished left copies of the old pair
/// beside the paths, named `<file>.previous`. Every step is ordered so that
/// what is left says what to do: the copies are made certificate first and
/// removed key first, and the pair is put back certificate first.
///
/// - Both copies: a switch may be half done. Put the old pair back.
/// - Only the key's copy: an earlier run was putting the pair back and had
///   done the certificate. Finish with the key.
/// - Only the certificate's copy: the copies were being made (nothing was
///   switched) or being removed (both were switched). The pair at the paths
///   is whole; remove the copy.
fn restore_interrupted(certificate: &Path, private_key: &Path) -> Result<()> {
    let (kept_key, kept_certificate) = (
        beside(private_key, ".previous"),
        beside(certificate, ".previous"),
    );
    if kept_key.is_file() {
        if kept_certificate.is_file() {
            std::fs::rename(&kept_certificate, certificate)?;
            killed_at("while-putting-back");
        }
        std::fs::rename(&kept_key, private_key)?;
    } else if kept_certificate.is_file() {
        std::fs::remove_file(&kept_certificate)?;
    }
    // Unfinished files of that rotation are never used.
    for path in [private_key, certificate] {
        for mark in [".rotating", ".previous.writing"] {
            let _ = std::fs::remove_file(beside(path, mark));
        }
    }
    Ok(())
}

/// A copy appears under its name only when it is complete.
fn keep_copy(copy: &Path, bytes: &[u8]) -> Result<()> {
    let writing = beside(copy, ".writing");
    private_write(&writing, bytes)?;
    std::fs::rename(&writing, copy)?;
    Ok(())
}

/// Test builds only: end the process at a named point of the switch, as a
/// kill at that moment would.
#[cfg(feature = "test-support")]
fn killed_at(point: &str) {
    if std::env::var("CONNECT_TEST_KILL_ROTATION").as_deref() == Ok(point) {
        std::process::abort();
    }
}
#[cfg(not(feature = "test-support"))]
fn killed_at(_point: &str) {}

/// Both new files are written completely beside the old ones before either
/// takes its place. Whatever fails, the old pair is whole at its paths.
fn replace_pair(
    certificate: &Path,
    private_key: &Path,
    new_certificate: &[u8],
    new_private_key: &[u8],
) -> Result<()> {
    use anyhow::Context;
    let (next_key, next_certificate) = (
        beside(private_key, ".rotating"),
        beside(certificate, ".rotating"),
    );
    let (kept_key, kept_certificate) = (
        beside(private_key, ".previous"),
        beside(certificate, ".previous"),
    );
    let old = (std::fs::read(private_key)?, std::fs::read(certificate)?);
    for copy in [&kept_key, &kept_certificate] {
        anyhow::ensure!(
            !copy.exists(),
            "{} is in the way of the rotation",
            copy.display()
        );
    }
    let mut created: Vec<&Path> = Vec::new();
    let mut switch = || -> Result<()> {
        for (path, bytes) in [
            (&next_key, new_private_key),
            (&next_certificate, new_certificate),
        ] {
            private_write(path, bytes)
                .with_context(|| format!("{} is in the way of the rotation", path.display()))?;
            created.push(path);
        }
        // The certificate's copy first: see `restore_interrupted`.
        keep_copy(&kept_certificate, &old.1)?;
        created.push(&kept_certificate);
        keep_copy(&kept_key, &old.0)?;
        created.push(&kept_key);
        std::fs::rename(&next_key, private_key)?;
        killed_at("between-switches");
        std::fs::rename(&next_certificate, certificate)?;
        killed_at("after-switches");
        Ok(())
    };
    if let Err(error) = switch() {
        // Only files that this call created are touched; a file that was in
        // the way stays for the operator to look at.
        if created.len() == 4 {
            restore_interrupted(certificate, private_key)?;
        } else {
            for path in created {
                let _ = std::fs::remove_file(path);
            }
            for path in [&kept_key, &kept_certificate] {
                let _ = std::fs::remove_file(beside(path, ".writing"));
            }
        }
        return Err(error);
    }
    // The key's copy first: a lone certificate copy means "clean up".
    std::fs::remove_file(&kept_key)?;
    killed_at("between-clean-ups");
    std::fs::remove_file(&kept_certificate)?;
    for path in [private_key, certificate] {
        if let Some(parent) = path.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
    }
    Ok(())
}
