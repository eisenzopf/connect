//! The actual CLI mailbox stays full while two signed Sessions decode real AV.
use super::*;
use connect_server::cli::media_diagnostics::{buffered_for_test, Reporter};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read, Write},
    process::{Child, Command, Stdio},
    sync::{atomic::AtomicUsize, mpsc, Condvar},
};

const CHILD: &str = "CONNECT_G6058_DIAGNOSTIC_PRESSURE_CHILD";
const EVIDENCE: &str = "CONNECT_G6058_DIAGNOSTIC_PRESSURE_EVIDENCE";
const NAME: &str = "ephemeral_established_six_source_av_survives_full_production_diagnostic_sink";

#[derive(Default)]
struct Gate {
    released: Mutex<bool>,
    wake: Condvar,
    writes: AtomicUsize,
}
struct HeldSink {
    gate: Arc<Gate>,
    entered: Option<mpsc::SyncSender<()>>,
}
impl Write for HeldSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.gate.writes.fetch_add(1, Ordering::AcqRel);
        if let Some(entered) = self.entered.take() {
            let _ = entered.send(());
            let mut released = self.gate.released.lock().unwrap_or_else(|p| p.into_inner());
            while !*released {
                released = self
                    .gate
                    .wake
                    .wait(released)
                    .unwrap_or_else(|p| p.into_inner());
            }
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
struct SinkOwner {
    gate: Arc<Gate>,
    reporter: Option<Reporter>,
}
impl Drop for SinkOwner {
    fn drop(&mut self) {
        *self.gate.released.lock().unwrap_or_else(|p| p.into_inner()) = true;
        self.gate.wake.notify_all();
        // Reporter::drop sends Stop and joins its real thread. The sink must
        // already be released even when an original AV assertion unwinds.
        drop(self.reporter.take());
    }
}

async fn held_sink_case() {
    let gate = Arc::new(Gate::default());
    let (entered, observed) = mpsc::sync_channel(1);
    let (output, reporter, capacity) = buffered_for_test(HeldSink {
        gate: gate.clone(),
        entered: Some(entered),
    })
    .unwrap();
    let owner = SinkOwner {
        gate: gate.clone(),
        reporter: Some(reporter),
    };
    assert_eq!(capacity, 1024, "use the unchanged production CLI queue");
    tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(output.clone())
        .with_env_filter("warn,connect_fixture::diagnostic_pressure=info,connect_service::canonical_native=debug,quinn_proto::datagram_queue=debug")
        .try_init().expect("fresh exact child owns its one global diagnostic subscriber");
    tracing::info!(target: "connect_fixture::diagnostic_pressure", phase="hold", "bounded diagnostic pressure");
    observed
        .recv_timeout(Duration::from_secs(2))
        .expect("actual sink write entered");
    for sequence in 0..=capacity {
        tracing::info!(target: "connect_fixture::diagnostic_pressure", sequence, "bounded diagnostic pressure");
    }
    let before = output.dropped_events_for_test();
    assert!(
        before > 0,
        "the actual bounded mailbox is full before AV starts"
    );
    assert_eq!(gate.writes.load(Ordering::Acquire), 1);
    let stop = CancellationToken::new();
    let pumping = stop.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let produced = attempts.clone();
    let pressure = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = pumping.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_millis(20)) => {
                    produced.fetch_add(1, Ordering::AcqRel);
                    tracing::info!(target: "connect_fixture::diagnostic_pressure", phase="av", "bounded diagnostic pressure");
                }
            }
        }
    });
    // This remains the unchanged normal SDK/server six-source proof, including
    // both original matching-Writer and exclusive-SQL stalls and all AV checks.
    let result = AssertUnwindSafe(initial_six_source_av(Scenario::EphemeralEstablished))
        .catch_unwind()
        .await;
    stop.cancel();
    let pressure_join = pressure.await;
    let after = output.dropped_events_for_test();
    let held_writes = gate.writes.load(Ordering::Acquire);
    let still_held = !*gate.released.lock().unwrap_or_else(|p| p.into_inner());
    drop(owner); // release THEN join, before any following assertion or unwind
    let receipt = json!({"queue_capacity":capacity,"dropped_before_av":before,
        "dropped_after_av":after,"pressure_attempts":attempts.load(Ordering::Acquire),
        "sink_writes_while_held":held_writes,"sink_held_through_av_cleanup":still_held,
        "pressure_task_joined":pressure_join.is_ok(),"reporter_joined":true,
        "sink_writes_after_release":gate.writes.load(Ordering::Acquire),
        "actual_av_completed":result.is_ok(),"scope":"two Sessions, six original signed Opus/VP8 sources plus matching Writer and exclusive SQL; no matrix"});
    let directory = std::path::PathBuf::from(std::env::var_os(EVIDENCE).unwrap());
    std::fs::write(
        directory.join("sink.json"),
        serde_json::to_vec_pretty(&receipt).unwrap(),
    )
    .unwrap();
    eprintln!("diagnostic_pressure_receipt={receipt}");
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    pressure_join.unwrap();
    assert!(still_held);
    assert_eq!(
        held_writes, 1,
        "no sink drainage made the media checks pass"
    );
    assert!(attempts.load(Ordering::Acquire) > 0 && after > before);
    assert!(gate.writes.load(Ordering::Acquire) >= capacity + 1);
}

struct ChildOwner {
    child: Child,
    reaped: bool,
}
impl Drop for ChildOwner {
    fn drop(&mut self) {
        if !self.reaped {
            use rustix::process::{kill_process_group, Pid, Signal};
            if let Some(pid) = Pid::from_raw(self.child.id() as i32) {
                let _ = kill_process_group(pid, Signal::KILL);
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
fn binary_digest(path: &std::path::Path) -> String {
    let mut file = std::fs::File::open(path).unwrap();
    let mut hash = Sha256::new();
    let mut bytes = [0; 64 * 1024];
    loop {
        let read = file.read(&mut bytes).unwrap();
        if read == 0 {
            break;
        }
        hash.update(&bytes[..read]);
    }
    format!("{:x}", hash.finalize())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn ephemeral_established_six_source_av_survives_full_production_diagnostic_sink() {
    let case = format!("{}::{NAME}", module_path!().split_once("::").unwrap().1);
    if let Ok(marker) = std::env::var(CHILD) {
        let (expected, nonce) = marker.split_once('|').unwrap();
        assert_eq!(expected, case);
        uuid::Uuid::parse_str(nonce).unwrap();
        held_sink_case().await;
        return;
    }
    // The parent suite never installs a subscriber. Only this exact child does,
    // so other integration tests and their diagnostic configuration are intact.
    let nonce = uuid::Uuid::new_v4();
    let directory = std::env::temp_dir().join(format!("g6058-diagnostic-pressure-{nonce}"));
    std::fs::create_dir(&directory).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    let executable = std::env::current_exe().unwrap();
    let digest = binary_digest(&executable);
    let log = std::fs::File::create(directory.join("child.log")).unwrap();
    let mut command = Command::new(&executable);
    command
        .args(["--exact", &case, "--nocapture", "--test-threads=1"])
        .env(CHILD, format!("{case}|{nonce}"))
        .env(EVIDENCE, &directory)
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log));
    use std::os::unix::process::CommandExt;
    command.process_group(0);
    let mut owner = ChildOwner {
        child: command.spawn().unwrap(),
        reaped: false,
    };
    let pid = owner.child.id();
    let until = Instant::now() + Duration::from_secs(60);
    let mut timed_out = false;
    let status = loop {
        if let Some(status) = owner.child.try_wait().unwrap() {
            owner.reaped = true;
            break status;
        }
        if Instant::now() >= until {
            timed_out = true;
            use rustix::process::{kill_process_group, Pid, Signal};
            let _ = kill_process_group(Pid::from_raw(pid as i32).unwrap(), Signal::KILL);
            let _ = owner.child.kill();
            let status = owner.child.wait().unwrap();
            owner.reaped = true;
            break status;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let receipt = json!({"case":case,"pid":pid,"process_group":pid,"joined":owner.reaped,
        "outer_timeout":timed_out,"exit_code":status.code(),"binary_sha256":digest,
        "binary_sha256_after":binary_digest(&executable),"private_evidence":directory});
    std::fs::write(
        directory.join("child.json"),
        serde_json::to_vec_pretty(&receipt).unwrap(),
    )
    .unwrap();
    eprintln!("diagnostic_pressure_child={receipt}");
    assert!(
        !timed_out && status.success(),
        "actual isolated diagnostic/AV proof failed; evidence={}",
        directory.display()
    );
    assert_eq!(binary_digest(&executable), digest);
    let sink: Value =
        serde_json::from_slice(&std::fs::read(directory.join("sink.json")).unwrap()).unwrap();
    assert_eq!(sink["actual_av_completed"], true);
    assert_eq!(sink["reporter_joined"], true);
    assert_eq!(sink["sink_held_through_av_cleanup"], true);
}
