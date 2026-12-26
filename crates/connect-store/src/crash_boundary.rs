//! Real process deaths at one exact durable boundary. The child runs its own
//! installation and exits; the parent then opens what reached the disk.
//! No product code knows about these stages.
use crate::Store;
use connect_protocol::Limits;
use rusqlite::functions::FunctionFlags;
use serde_json::Value;
use std::{io::Write, path::PathBuf, process};

const STAGE: &str = "CONNECT_CRASH_STAGE";
const STATE: &str = "CONNECT_CRASH_STATE";
const CALLS: &str = "CONNECT_CRASH_CALLS";
const DIED: i32 = 86;

/// Child side.
pub(crate) fn stage() -> String {
    std::env::var(STAGE).unwrap()
}
/// Leave what the parent needs to find this installation again.
pub(crate) fn note(state: &Value) {
    std::fs::write(
        std::env::var_os(STATE).unwrap(),
        serde_json::to_vec(state).unwrap(),
    )
    .unwrap();
}
/// Record one submission to the outside world, as a provider would see it.
pub(crate) fn submitted() {
    let mut calls = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(std::env::var_os(CALLS).unwrap())
        .unwrap();
    calls.write_all(b"submitted\n").unwrap();
    calls.sync_all().unwrap();
    if stage() == "external:after-submit" {
        process::exit(DIED);
    }
}
/// Run one durable step. `before-commit` dies inside its open transaction,
/// after its fact row is written; `after-commit` dies once it has returned.
pub(crate) fn boundary<T>(store: &Store, name: &str, step: impl FnOnce() -> T) -> T {
    let stage = stage();
    if stage == format!("{name}:before-commit") {
        let c = store.connection().unwrap();
        c.create_scalar_function(
            "fixture_process_death",
            0,
            FunctionFlags::SQLITE_UTF8,
            |_| -> rusqlite::Result<i64> { process::exit(DIED) },
        )
        .unwrap();
        // Temporary, so the trigger dies with this process.
        c.execute_batch(
            "CREATE TEMP TRIGGER fixture_death AFTER INSERT ON main.durable_journal_facts
             BEGIN SELECT fixture_process_death(); END;",
        )
        .unwrap();
    }
    let value = step();
    if stage == format!("{name}:after-commit") {
        process::exit(DIED);
    }
    value
}

/// Parent side.
pub(crate) struct Crashed {
    pub(crate) state: Value,
    calls: PathBuf,
    _dir: tempfile::TempDir,
}
impl Crashed {
    pub(crate) fn run(worker: &str, stage: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let calls = dir.path().join("external-calls.txt");
        let state = dir.path().join("state.json");
        let output = process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", worker, "--nocapture"])
            // The child's installation outlives it inside this directory.
            .env("TMPDIR", dir.path())
            .env(STAGE, stage)
            .env(STATE, &state)
            .env(CALLS, &calls)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(DIED),
            "{stage}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        Self {
            state: serde_json::from_slice(&std::fs::read(state).unwrap()).unwrap(),
            calls,
            _dir: dir,
        }
    }
    pub(crate) fn text(&self, name: &str) -> &str {
        self.state[name].as_str().unwrap()
    }
    pub(crate) fn open(&self) -> Store {
        let path = PathBuf::from(self.text("path"));
        Store::open_owned_for_test(&path, Limits::default()).unwrap()
    }
    pub(crate) fn calls(&self) -> usize {
        std::fs::read_to_string(&self.calls)
            .unwrap_or_default()
            .lines()
            .count()
    }
}
