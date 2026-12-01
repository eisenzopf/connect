//! Keep diagnostic sink I/O off every runtime task, including shared media workers.
use std::{
    io::{self, Write},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{sync_channel, SyncSender},
        Arc,
    },
    thread::{self, JoinHandle},
};
use tracing_subscriber::fmt::MakeWriter;

const QUEUE_DEPTH: usize = 1024;
const MAX_EVENT_BYTES: usize = 4096;

enum Message {
    Event(Vec<u8>),
    Stop,
}

struct Mailbox {
    tx: SyncSender<Message>,
    dropped: AtomicUsize,
}

#[derive(Clone)]
pub struct Output(Option<Arc<Mailbox>>);

pub struct EventWriter<'a> {
    mailbox: Option<&'a Mailbox>,
    bytes: Vec<u8>,
    oversized: bool,
}

impl<'a> MakeWriter<'a> for Output {
    type Writer = EventWriter<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        EventWriter {
            mailbox: self.0.as_deref(),
            bytes: Vec::new(),
            oversized: false,
        }
    }
}

impl Write for EventWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.mailbox.is_some() && !self.oversized {
            if bytes.len() <= MAX_EVENT_BYTES - self.bytes.len() {
                self.bytes.extend_from_slice(bytes);
            } else {
                self.oversized = true;
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for EventWriter<'_> {
    fn drop(&mut self) {
        if let Some(mailbox) = self.mailbox {
            let bytes = std::mem::take(&mut self.bytes);
            if self.oversized
                || !bytes.is_empty() && mailbox.tx.try_send(Message::Event(bytes)).is_err()
            {
                mailbox.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

pub struct Reporter {
    mailbox: Arc<Mailbox>,
    worker: Option<JoinHandle<()>>,
}

impl Drop for Reporter {
    fn drop(&mut self) {
        // The CLI owns this guard through shutdown, after the media drivers
        // and their actual source/target connections have joined.
        let _ = self.mailbox.tx.send(Message::Stop);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub fn stderr() -> (Output, Option<Reporter>) {
    match buffered(io::stderr(), QUEUE_DEPTH) {
        Ok((output, reporter)) => (output, Some(reporter)),
        Err(error) => {
            let _ = writeln!(io::stderr(), "Media diagnostics unavailable: {error}");
            (Output(None), None)
        }
    }
}

/// Exercise the production mailbox with its unchanged capacity and sink worker.
#[cfg(feature = "test-support")]
pub fn buffered_for_test(
    sink: impl Write + Send + 'static,
) -> io::Result<(Output, Reporter, usize)> {
    let (output, reporter) = buffered(sink, QUEUE_DEPTH)?;
    Ok((output, reporter, QUEUE_DEPTH))
}

#[cfg(feature = "test-support")]
impl Output {
    pub fn dropped_events_for_test(&self) -> usize {
        self.0
            .as_ref()
            .map_or(0, |mailbox| mailbox.dropped.load(Ordering::Relaxed))
    }
}

pub(crate) fn buffered(
    mut sink: impl Write + Send + 'static,
    queue_depth: usize,
) -> io::Result<(Output, Reporter)> {
    let (tx, rx) = sync_channel(queue_depth);
    let mailbox = Arc::new(Mailbox {
        tx,
        dropped: AtomicUsize::new(0),
    });
    let status = mailbox.clone();
    let worker = thread::Builder::new()
        .name("connect-media-diagnostics".into())
        .spawn(move || {
            while let Ok(Message::Event(line)) = rx.recv() {
                if sink.write_all(&line).is_err() {
                    status.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
            let dropped = status.dropped.load(Ordering::Relaxed);
            if dropped != 0 {
                let _ = writeln!(sink, "Media diagnostics dropped_events={dropped}");
            }
            let _ = sink.flush();
        })?;
    Ok((
        Output(Some(mailbox.clone())),
        Reporter {
            mailbox,
            worker: Some(worker),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Mutex, time::Duration};

    struct HeldSink {
        bytes: Arc<Mutex<Vec<u8>>>,
        entered: Option<SyncSender<()>>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl Write for HeldSink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if let Some(entered) = self.entered.take() {
                entered.send(()).unwrap();
                self.release.recv_timeout(Duration::from_secs(2)).unwrap();
            }
            self.bytes.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct SharedSink(Arc<Mutex<HeldSink>>);

    impl Write for SharedSink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.lock().unwrap().flush()
        }
    }

    #[test]
    fn full_and_oversized_queue_events_do_not_block_and_preserve_retained_lines() {
        let (entered, busy) = sync_channel(1);
        let (release, waiting) = sync_channel(1);
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let (output, reporter) = buffered(
            HeldSink {
                bytes: bytes.clone(),
                entered: Some(entered),
                release: waiting,
            },
            1,
        )
        .unwrap();
        output.make_writer().write_all(b"first=1\n").unwrap();
        busy.recv_timeout(Duration::from_secs(1)).unwrap();
        output.make_writer().write_all(b"second=2\n").unwrap();
        output.make_writer().write_all(b"overflow=3\n").unwrap();
        output
            .make_writer()
            .write_all(&[0; MAX_EVENT_BYTES + 1])
            .unwrap();
        release.send(()).unwrap();
        drop(reporter);
        assert_eq!(
            bytes.lock().unwrap().as_slice(),
            b"first=1\nsecond=2\nMedia diagnostics dropped_events=2\n"
        );
    }

    #[test]
    fn diagnostics_on_dedicated_shared_and_unnamed_workers_bypass_a_held_sink() {
        for lane in [
            Some("connect-quic-io"),
            Some("connect-webrtc-io"),
            Some("uctp-native-media"),
            Some("tokio-runtime-worker"),
            Some("sip-rtp"),
            None,
        ] {
            let (entered, busy) = sync_channel(1);
            let (release, waiting) = sync_channel(1);
            let (media_done, observed) = sync_channel(1);
            let bytes = Arc::new(Mutex::new(Vec::new()));
            let sink = SharedSink(Arc::new(Mutex::new(HeldSink {
                bytes: bytes.clone(),
                entered: Some(entered),
                release: waiting,
            })));
            let (output, reporter) = buffered(sink.clone(), 2).unwrap();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .without_time()
                .with_writer(output)
                .finish();
            let dispatch = tracing::Dispatch::new(subscriber);
            tracing::dispatcher::with_default(&dispatch, || {
                tracing::info!(target: "quinn_proto::datagram_queue", "hold the sink");
            });
            busy.recv_timeout(Duration::from_secs(1)).unwrap();
            let mut worker = thread::Builder::new();
            if let Some(lane) = lane {
                worker = worker.name(lane.into());
            }
            let worker = worker
                .spawn(move || {
                    tracing::dispatcher::with_default(&dispatch, || {
                        tracing::info!(target: "rvoip_sip::media", "media lane event");
                    });
                    media_done.send(()).unwrap();
                })
                .unwrap();
            let progress = observed.recv_timeout(Duration::from_secs(1));
            release.send(()).unwrap();
            worker.join().unwrap();
            drop(reporter);
            progress.expect(lane.unwrap_or("unnamed worker"));
            assert!(String::from_utf8_lossy(&bytes.lock().unwrap()).contains("media lane event"));
        }
    }
}
