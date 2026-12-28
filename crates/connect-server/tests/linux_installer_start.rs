//! The Linux installer moves the configuration of `connect init` to another
//! directory. The real program must start from the file that it writes there.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]
use std::{
    path::{Path, PathBuf},
    process::Command,
};

#[path = "support/program.rs"]
mod program;
use program::{connect, starts};

/// Run the installer's own function on an initialized state directory.
fn installed_configuration(state: &Path) -> String {
    let installer = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/linux/install.py");
    let output = Command::new("python3")
        .args([
            "-B",
            "-c",
            "import pathlib, runpy, sys\n\
             installer = runpy.run_path(sys.argv[1])\n\
             print(installer['installed_configuration'](pathlib.Path(sys.argv[2])), end='')",
        ])
        .args([&installer, state])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}
#[tokio::test]
async fn the_program_starts_from_the_installed_configuration_and_from_its_restored_backup() {
    let temp = tempfile::tempdir().unwrap();
    let directory = |name: &str| -> PathBuf { temp.path().join(name) };
    let text = |path: &Path| path.to_str().unwrap().to_owned();
    let state = directory("installation");
    connect(&[
        "init",
        "--directory",
        &text(&state),
        "--bind",
        "127.0.0.1:0",
    ]);
    let etc = directory("etc");
    std::fs::create_dir(&etc).unwrap();
    let config = etc.join("server.toml");
    std::fs::write(&config, installed_configuration(&state)).unwrap();
    starts(&config, temp.path()).await;

    // The next release can have other rules, so the copy in the state
    // directory must not decide whether the server starts.
    std::fs::write(state.join("connect.yaml"), "version: 1\n").unwrap();
    starts(&config, temp.path()).await;

    let backup = directory("backup");
    connect(&[
        "backup",
        "--server-config",
        &text(&config),
        "--config",
        &text(&state.join("operator.toml")),
        "--output",
        &text(&backup),
    ]);
    std::fs::remove_dir_all(&state).unwrap();
    let restored = directory("restored");
    connect(&[
        "restore",
        "--backup",
        &text(&backup),
        "--directory",
        &text(&restored),
    ]);
    let config = etc.join("restored.toml");
    std::fs::write(&config, installed_configuration(&restored)).unwrap();
    starts(&config, temp.path()).await;
}
