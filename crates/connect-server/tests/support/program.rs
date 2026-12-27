//! The built `connect` program, run as an operator or a service runs it.
use std::{
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, BufReader};

/// An installed candidate can take the place of the program built here.
fn binary() -> PathBuf {
    std::env::var_os("CONNECT_TEST_BINARY")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_connect").into())
        .into()
}
/// Run one command of the built program and return its standard output.
pub(super) fn connect(arguments: &[&str]) -> Vec<u8> {
    let output = Command::new(binary()).args(arguments).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}
/// Start the program as the service does, wait until it is ready and stop it.
pub(super) async fn starts(config: &Path, working_directory: &Path) {
    let log = config.with_extension("log");
    let mut child = tokio::process::Command::new(binary())
        .args(["serve", "--config"])
        .arg(config)
        .current_dir(working_directory)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.starts_with("ready transport=quic") {
                return true;
            }
        }
        false
    })
    .await;
    assert!(
        matches!(ready, Ok(true)),
        "server is not ready ({ready:?}): {}",
        std::fs::read_to_string(&log).unwrap()
    );
    // Keep draining, so the program can never block on this pipe.
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();
    rustix::process::kill_process(pid, rustix::process::Signal::TERM).unwrap();
    assert!(child.wait().await.unwrap().success());
}
