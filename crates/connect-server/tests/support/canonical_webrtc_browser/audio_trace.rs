//! Explicit synthetic-lane diagnostics. No per-packet console or file writes.
use std::{
    collections::BTreeMap,
    fs::OpenOptions,
    io::{self, Write},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender},
        Arc,
    },
    thread::JoinHandle,
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{field::Visit, Event, Subscriber};
use tracing_subscriber::{
    filter::{filter_fn, LevelFilter},
    layer::{Context, SubscriberExt},
    util::SubscriberInitExt,
    EnvFilter, Layer,
};

const MAX_EVENTS: usize = 65_536;
const MEDIA_ADMISSION_TARGET: &str = "connect_service::original_replacement_terminal";
const MAX_BYTES: usize = 32 * 1024 * 1024;
const TARGETS: &[&str] = &[
    "rvoip_webrtc_stack::owned_rtp",
    "rvoip_core::audio_path",
    "rvoip_core::managed_audio_cut_timing",
    "rvoip_webrtc::audio_timing",
    "rvoip_webrtc::canonical::media",
    "connect_service::canonical_packet",
    MEDIA_ADMISSION_TARGET,
    "connect_store::sql_custody",
];
const FIELDS: &[&str] = &[
    "log.target",
    "connection",
    "logical_id",
    "connection_generation",
    "leaf",
    "sending",
    "error",
    "role",
    "detail",
    "owned_file_custody",
    "receiving",
    "private",
    "source_ssrc",
    "target_ssrc",
    "source_timestamp",
    "wire_timestamp",
    "step",
    "message",
    "source",
    "target",
    "stream",
    "stage",
    "count",
    "medium",
    "reason",
    "problem",
    "result",
    "ssrc",
    "sequence",
    "sequence_number",
    "timestamp",
    "rtp_timestamp",
    "timestamp_rtp",
    "payload_type",
    "bytes",
    "samples",
    "sources",
    "source_count",
    "discarded_chunks",
    "accepted",
    "age_us",
    "elapsed_us",
    "file",
    "line",
    "read_us",
    "publish_us",
    "write_us",
    "codec",
    "received_us",
    "original_age_us",
    "selected_rtp",
    "selected_to_commit_us",
    "private_prefix_quanta",
    "original_rtp",
    "followup_sampled_unix_us",
    "armed_to_original_us",
    "original_to_commit_us",
    "commit_to_followup_us",
];

// The subscriber runs on the thread emitting the media event. Only the collector
// owns retained rows, serializes JSON, or writes the private artifact.
struct Observation {
    at: u128,
    target: &'static str,
    level: &'static str,
    fields: Fields,
}
enum Message {
    Event(Observation),
    Finish,
}
#[derive(Default)]
struct Counts {
    overflow: AtomicU64,
    successes: AtomicU64,
    console_omissions: AtomicU64,
}
#[derive(Clone)]
struct Capture {
    sender: SyncSender<Message>,
    counts: Arc<Counts>,
}
#[derive(Default)]
struct Fields(BTreeMap<String, serde_json::Value>);
impl Fields {
    fn put(&mut self, field: &tracing::field::Field, value: serde_json::Value) {
        if FIELDS.contains(&field.name()) {
            self.0.insert(field.name().into(), value);
        }
    }
}
impl Visit for Fields {
    fn record_u64(&mut self, f: &tracing::field::Field, v: u64) {
        self.put(f, v.into());
    }
    fn record_i64(&mut self, f: &tracing::field::Field, v: i64) {
        self.put(f, v.into());
    }
    fn record_bool(&mut self, f: &tracing::field::Field, v: bool) {
        self.put(f, v.into());
    }
    fn record_f64(&mut self, f: &tracing::field::Field, v: f64) {
        self.put(f, serde_json::json!(v));
    }
    fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
        if FIELDS.contains(&f.name()) {
            self.put(f, v.chars().take(256).collect::<String>().into());
        }
    }
    fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
        if FIELDS.contains(&f.name()) {
            self.record_str(f, &format!("{v:?}"));
        }
    }
}
impl<S: Subscriber> Layer<S> for Capture {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let bridged_target = fields
            .0
            .remove("log.target")
            .and_then(|value| value.as_str().map(str::to_owned));
        let target = if event.metadata().target() == "log" {
            match bridged_target.as_deref() {
                Some("rvoip_webrtc_stack::owned_rtp") => "rvoip_webrtc_stack::owned_rtp",
                _ => return,
            }
        } else {
            event.metadata().target()
        };
        if target == MEDIA_ADMISSION_TARGET
            && !matches!(
                fields.0.get("leaf").and_then(serde_json::Value::as_str),
                Some(
                    "controller-state-before-policy-would-block"
                        | "controller-state-after-policy-would-block"
                )
            )
        {
            return;
        }
        if target == "rvoip_webrtc_stack::owned_rtp" {
            let refusal = fields
                .0
                .get("message")
                .and_then(|value| value.as_str())
                .and_then(|message| {
                    message.strip_prefix("Original guarded RTC RTP write refused stage=")
                })
                .and_then(|detail| detail.split_once(" error="))
                .filter(|(stage, _)| {
                    stage.len() <= 64 && stage.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
                })
                .map(|(stage, error)| (stage.to_owned(), error.to_owned()));
            if let Some((stage, error)) = refusal {
                fields.0.insert("stage".into(), stage.into());
                fields.0.insert("error".into(), error.into());
            }
        }
        if target == "connect_service::canonical_packet"
            && fields.0.get("message")
                == Some(&serde_json::json!("Current native packet authority"))
            && !fields.0.contains_key("problem")
        {
            self.counts.successes.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let observation = Observation {
            at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
            target,
            level: event.metadata().level().as_str(),
            fields,
        };
        if let Err(mpsc::TrySendError::Full(_)) = self.sender.try_send(Message::Event(observation))
        {
            self.counts.overflow.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// The formatting layer gives the writer one complete event. Keep the limits
// independent of timeline storage so a blocked terminal cannot evict evidence.
#[derive(Clone)]
struct ConsoleWriter {
    sender: SyncSender<Option<Vec<u8>>>,
    counts: Arc<Counts>,
}
impl Write for ConsoleWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > 8192 || self.sender.try_send(Some(bytes.to_vec())).is_err() {
            self.counts
                .console_omissions
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) struct TraceGuard {
    capture: Capture,
    worker: Option<JoinHandle<io::Result<()>>>,
    console: Option<(ConsoleWriter, JoinHandle<io::Result<()>>)>,
}
impl TraceGuard {
    fn open(
        allowed: &Path,
        directory: &Path,
        max_events: usize,
        max_bytes: usize,
    ) -> io::Result<Self> {
        let allowed = allowed.canonicalize()?;
        let directory = directory.canonicalize()?;
        if !directory.starts_with(allowed) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Audio diagnostics require an ignored local directory",
            ));
        }
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(directory.join("core-audio-timeline.json"))?;
        let (sender, receiver) = mpsc::sync_channel(max_events.clamp(1, 256));
        let counts = Arc::new(Counts::default());
        let capture = Capture {
            sender,
            counts: counts.clone(),
        };
        let worker = std::thread::Builder::new()
            .name("audio-trace".into())
            .spawn(move || collect(file, receiver, &counts, max_events, max_bytes))?;
        Ok(Self {
            capture,
            worker: Some(worker),
            console: None,
        })
    }
    fn console_writer(
        &mut self,
        mut sink: impl Write + Send + 'static,
    ) -> io::Result<ConsoleWriter> {
        let (sender, receiver) = mpsc::sync_channel::<Option<Vec<u8>>>(128);
        let writer = ConsoleWriter {
            sender,
            counts: self.capture.counts.clone(),
        };
        let worker = std::thread::Builder::new()
            .name("audio-trace-console".into())
            .spawn(move || {
                while let Ok(Some(bytes)) = receiver.recv() {
                    sink.write_all(&bytes)?;
                }
                sink.flush()
            })?;
        self.console = Some((writer.clone(), worker));
        Ok(writer)
    }
    fn flush(&mut self) -> io::Result<()> {
        let console_result = self
            .console
            .take()
            .map(|(writer, worker)| {
                let _ = writer.sender.send(None);
                worker
                    .join()
                    .map_err(|_| io::Error::other("console writer panicked"))?
            })
            .transpose();
        let Some(worker) = self.worker.take() else {
            return Ok(());
        };
        // Only the fixture teardown waits for the evidence writer.
        let _ = self.capture.sender.send(Message::Finish);
        worker
            .join()
            .map_err(|_| io::Error::other("audio trace collector panicked"))??;
        console_result.map(|_| ())
    }
}

fn collect(
    mut file: impl Write,
    receiver: Receiver<Message>,
    counts: &Counts,
    max_events: usize,
    max_bytes: usize,
) -> io::Result<()> {
    let mut rows = Vec::new();
    let mut size = 0;
    let mut omitted = 0u64;
    while let Ok(Message::Event(event)) = receiver.recv() {
        if rows.len() >= max_events {
            omitted += 1;
            continue;
        }
        let row = serde_json::to_vec(&serde_json::json!({
            "unix_nanos":event.at, "target":event.target, "level":event.level,
            "fields":event.fields.0,
        }))?;
        if row.len() > max_bytes.saturating_sub(size) {
            omitted += 1;
            continue;
        }
        size += row.len();
        rows.push(row);
    }
    drop(receiver);
    let overflow = counts.overflow.load(Ordering::Relaxed);
    let header = serde_json::json!({
        "scope":"Bounded numeric synthetic-lane source/mixer/publication/write diagnostics; not a normal-profile qualification",
        "maximum_events":max_events, "maximum_event_bytes":max_bytes,
        "captured_event_bytes":size, "omitted_events":omitted + overflow,
        "queue_overflow_events":overflow,
        "omitted_console_writes":counts.console_omissions.load(Ordering::Relaxed),
        "suppressed_known_successes":counts.successes.load(Ordering::Relaxed),
        "selection":"Repeated successful Current native packet authority events are suppressed",
    });
    let mut prefix = serde_json::to_vec(&header)?;
    prefix.pop();
    file.write_all(&prefix)?;
    file.write_all(b",\"events\":[")?;
    for (i, row) in rows.iter().enumerate() {
        if i != 0 {
            file.write_all(b",")?;
        }
        file.write_all(row)?;
    }
    file.write_all(b"]}\n")
}
impl Drop for TraceGuard {
    fn drop(&mut self) {
        if let Err(error) = self.flush() {
            // A failed diagnostic must never replace the original test panic.
            eprintln!("Private audio timeline could not be written: {error}");
        }
    }
}

pub(super) fn install(root: &Path, console_filter: Option<&str>) -> Option<TraceGuard> {
    let directory = std::env::var_os("CONNECT_GATE6_CANONICAL_AUDIO_TRACE")?;
    let mut guard = TraceGuard::open(
        &root.join(".local"),
        Path::new(&directory),
        MAX_EVENTS,
        MAX_BYTES,
    )
    .expect("explicit private audio timeline destination");
    let subscriber =
        tracing_subscriber::registry().with(guard.capture.clone().with_filter(filter_fn(|meta| {
            TARGETS.contains(&meta.target()) || meta.target() == "log"
        })));
    let console = guard
        .console_writer(std::io::stderr())
        .expect("private audio console writer");
    match console_filter {
        Some(filter) => subscriber
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_timer(tracing_subscriber::fmt::time::uptime())
                    .with_writer(move || console.clone())
                    .with_filter(EnvFilter::new(filter)),
            )
            .try_init(),
        None => subscriber
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(move || console.clone())
                    .with_filter(LevelFilter::WARN),
            )
            .try_init(),
    }
    .expect("audio timeline subscriber must be the original test subscriber");
    Some(guard)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stalled_console_counts_omissions_and_never_blocks_the_emitter() {
        let (sender, receiver) = mpsc::sync_channel(1);
        let counts = Arc::new(Counts::default());
        let mut writer = ConsoleWriter {
            sender,
            counts: counts.clone(),
        };
        writer.write_all(b"first").unwrap();
        writer.write_all(b"still emitting").unwrap();
        writer.write_all(&[0; 8193]).unwrap();
        assert_eq!(counts.console_omissions.load(Ordering::Relaxed), 2);
        assert_eq!(receiver.try_recv().unwrap().unwrap(), b"first");
    }
    #[test]
    fn stalled_trace_collector_leaves_the_emitter_running_and_counts_overflow() {
        let (sender, receiver) = mpsc::sync_channel(2);
        let counts = Arc::new(Counts::default());
        let capture = Capture {
            sender,
            counts: counts.clone(),
        };
        // The receiver stays alive and deliberately consumes nothing until
        // the worker that emitted all four events confirms it has returned.
        let (done, completed) = mpsc::channel();
        let emitter = std::thread::spawn(move || {
            let subscriber = tracing_subscriber::registry().with(capture);
            tracing::subscriber::with_default(subscriber, || {
                for count in 0..4u64 {
                    tracing::trace!(target:"rvoip_core::audio_path", count);
                }
            });
            done.send(()).unwrap();
        });
        completed
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        emitter.join().unwrap();
        let mut bytes = Vec::new();
        collect(&mut bytes, receiver, &counts, 10, 4096).unwrap();
        let result: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(result["events"].as_array().unwrap().len(), 2);
        assert_eq!(result["queue_overflow_events"], 2);
        assert_eq!(result["omitted_events"], 2);
        assert_eq!(result["events"][0]["fields"]["count"], 0);
        assert_eq!(result["events"][1]["fields"]["count"], 1);
    }

    #[test]
    fn native_log_bridge_keeps_only_owned_writer_stage_and_error() {
        let root = tempfile::tempdir().unwrap();
        let guard = TraceGuard::open(root.path(), root.path(), 4, 4096).unwrap();
        let capture = guard.capture.clone();
        let subscriber = tracing_subscriber::registry().with(capture);
        tracing::subscriber::with_default(subscriber, || {
            tracing::trace!(target:"log", { "log.target" = "foreign" }, "synthetic-offlist-secret");
            tracing::trace!(target:"log", { "log.target" = "rvoip_webrtc_stack::owned_rtp" },
                "Original guarded RTC RTP write refused stage=clock-custody error=ErrRTPTransceiverCodecUnsupported");
        });
        drop(guard);
        let text = std::fs::read_to_string(root.path().join("core-audio-timeline.json")).unwrap();
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert!(!text.contains("synthetic-offlist-secret"));
        assert_eq!(value["events"].as_array().unwrap().len(), 1);
        assert_eq!(
            value["events"][0]["target"],
            "rvoip_webrtc_stack::owned_rtp"
        );
        assert_eq!(value["events"][0]["fields"]["stage"], "clock-custody");
        assert_eq!(
            value["events"][0]["fields"]["error"],
            "ErrRTPTransceiverCodecUnsupported"
        );
    }
    #[test]
    fn private_timeline_bounds_actual_events_whitelists_fields_and_flushes_on_unwind() {
        let root = tempfile::tempdir().unwrap();
        let result = std::panic::catch_unwind(|| {
            let guard = TraceGuard::open(root.path(), root.path(), 3, 4096).unwrap();
            let subscriber = tracing_subscriber::registry().with(guard.capture.clone());
            tracing::subscriber::with_default(subscriber, || {
                for count in 0..6u64 {
                    tracing::trace!(target:"rvoip_core::audio_path", count, source="fixture", stage="mixer-target", ignored_secret="synthetic-not-a-key");
                }
            });
            let _guard = guard;
            panic!("original controlled failure");
        });
        assert!(result.is_err());
        let file = root.path().join("core-audio-timeline.json");
        let text = std::fs::read_to_string(&file).unwrap();
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["events"].as_array().unwrap().len(), 3);
        assert_eq!(value["omitted_events"], 3);
        assert!(!text.contains("synthetic-not-a-key") && !text.contains("ignored_secret"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(file).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        assert!(TraceGuard::open(root.path(), root.path(), 3, 4096).is_err());
        assert_eq!(
            std::fs::read_to_string(root.path().join("core-audio-timeline.json")).unwrap(),
            text
        );
    }
    #[test]
    fn timeline_refuses_escaped_paths_and_records_byte_budget_omissions() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        assert!(TraceGuard::open(root.path(), outside.path(), 10, 1).is_err());
        #[cfg(unix)]
        {
            let link = root.path().join("outside");
            std::os::unix::fs::symlink(outside.path(), &link).unwrap();
            assert!(TraceGuard::open(root.path(), &link, 10, 1).is_err());
        }
        let guard = TraceGuard::open(root.path(), root.path(), 10, 1).unwrap();
        let capture = guard.capture.clone();
        let subscriber = tracing_subscriber::registry().with(capture);
        tracing::subscriber::with_default(subscriber, || {
            tracing::trace!(target:"rvoip_core::audio_path", count=1u64);
        });
        drop(guard);
        let value: serde_json::Value = serde_json::from_slice(
            &std::fs::read(root.path().join("core-audio-timeline.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(value["events"], serde_json::json!([]));
        assert_eq!(value["captured_event_bytes"], 0);
        assert_eq!(value["omitted_events"], 1);
    }
    #[test]
    fn repeated_successes_do_not_spend_the_refusal_timeline_budget() {
        let root = tempfile::tempdir().unwrap();
        let guard = TraceGuard::open(root.path(), root.path(), 1, 4096).unwrap();
        let capture = guard.capture.clone();
        let subscriber = tracing_subscriber::registry().with(capture);
        tracing::subscriber::with_default(subscriber, || {
            for _ in 0..2 {
                tracing::trace!(target:"connect_service::canonical_packet", connection="fixture", "Current native packet authority");
            }
            tracing::trace!(target:"connect_service::canonical_packet", connection="fixture", problem="authority-busy", "Current native packet authority");
        });
        drop(guard);
        let value: serde_json::Value = serde_json::from_slice(
            &std::fs::read(root.path().join("core-audio-timeline.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(value["suppressed_known_successes"], 2);
        assert_eq!(value["omitted_events"], 0);
        assert_eq!(value["events"].as_array().unwrap().len(), 1);
        assert_eq!(value["events"][0]["fields"]["problem"], "authority-busy");
    }

    #[test]
    fn sql_custody_capture_keeps_bounded_timing_fields_without_query_text() {
        let root = tempfile::tempdir().unwrap();
        let guard = TraceGuard::open(root.path(), root.path(), 4, 4096).unwrap();
        let capture = guard.capture.clone();
        let subscriber = tracing_subscriber::registry()
            .with(capture.with_filter(filter_fn(|metadata| TARGETS.contains(&metadata.target()))));
        tracing::subscriber::with_default(subscriber, || {
            tracing::trace!(target:"connect_store::sql_custody", elapsed_us=1_200u64,
                file="crates/connect-store/src/peer_authority/connection_media/snapshot.rs", line=181u64,
                query="synthetic-not-a-query", "Slow SQL custody unit");
        });
        drop(guard);
        let text = std::fs::read_to_string(root.path().join("core-audio-timeline.json")).unwrap();
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["events"].as_array().unwrap().len(), 1);
        assert_eq!(value["events"][0]["fields"]["elapsed_us"], 1200);
        assert_eq!(value["events"][0]["fields"]["line"], 181);
        assert!(!text.contains("synthetic-not-a-query"));
        assert!(value["events"][0]["fields"].get("query").is_none());
    }
}
