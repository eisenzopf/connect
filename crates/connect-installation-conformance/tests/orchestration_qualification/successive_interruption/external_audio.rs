//! B and D's real signed QUIC endpoints live in the supervisor and survive server death.
//! The server subprocess's fixture driver sends and samples their PCMU through local sockets.
use super::*;
use connect_client::ClientError;
use std::{collections::BTreeSet, net::SocketAddr};
use tokio::{net::UdpSocket, sync::mpsc, task::JoinHandle};

async fn socket() -> UdpSocket {
    UdpSocket::bind("127.0.0.1:0").await.unwrap()
}

pub(crate) struct ExternalAudio {
    connection: String,
    socket: UdpSocket,
}

impl ExternalAudio {
    pub(crate) async fn attach(
        dir: &Path,
        client: &CanonicalClientConfig,
        scope: CommandScope,
        original: &str,
        offer: Value,
    ) -> Self {
        let connection = scope.connection_id.clone().unwrap();
        let io = socket().await;
        write_ready(
            dir,
            &format!("{connection}-request"),
            &json!({"client":client,"scope":scope,"original":original,"offer":offer,"driver":io.local_addr().unwrap()}),
        );
        let address = read_when_ready(dir, &format!("{connection}-connected")).await;
        let address: SocketAddr = serde_json::from_value(address).unwrap();
        assert!(address.ip().is_loopback());
        io.connect(address).await.unwrap();
        io.writable().await.unwrap();
        Self {
            connection,
            socket: io,
        }
    }

    pub(crate) fn connection_id(&self) -> &str {
        &self.connection
    }

    pub(crate) fn send(&self, bytes: &[u8]) -> connect_client::Result<()> {
        self.socket
            .try_send(bytes)
            .map_err(|_| ClientError::Transport)?;
        Ok(())
    }

    pub(crate) async fn receive(&self) -> connect_client::Result<Vec<u8>> {
        let mut bytes = [0u8; sequence::SAMPLES];
        let n = self
            .socket
            .recv(&mut bytes)
            .await
            .map_err(|_| ClientError::Transport)?;
        Ok(bytes[..n].to_vec())
    }
}

/// These ordinals exceed the fixture's pre-crash sequence and uniquely identify
/// its surviving sender's probe datagrams, including after the listener restarts.
const PROBE_BASE: usize = 1900;
const PROBE_COUNT: usize = 12;

#[derive(Default)]
pub(super) struct Observations {
    before: BTreeSet<usize>,
    probes_seen: BTreeSet<usize>,
    receive_closed: bool,
    send_rejected: bool,
    probes_accepted: usize,
}
impl Observations {
    fn decoded(&mut self, frame: &[u8]) -> bool {
        let samples: [u8; sequence::SAMPLES] = frame.try_into().unwrap();
        let pcm = samples.map(|s| decode_ulaw(s) as f32);
        if let Some(n) = sequence::ordinal(&pcm, 2) {
            if n < PROBE_BASE {
                self.before.insert(n);
            } else {
                self.probes_seen.insert(n);
                return true;
            }
        }
        false
    }
}

pub(super) struct ExternalPeer {
    probe: mpsc::UnboundedSender<usize>,
    observations: std::sync::Arc<std::sync::Mutex<Observations>>,
    probing: std::sync::Arc<std::sync::atomic::AtomicBool>,
    task: JoinHandle<()>,
}

impl ExternalPeer {
    pub(super) async fn connect(dir: &Path, name: &str) -> Self {
        let request = read_when_ready(dir, &format!("{name}-request")).await;
        let config = serde_json::from_value(request["client"].clone()).unwrap();
        let scope: CommandScope = serde_json::from_value(request["scope"].clone()).unwrap();
        assert_eq!(scope.connection_id.as_deref(), Some(name));
        let mut peer = CanonicalClient::open(config)
            .await
            .unwrap()
            .prepare_private_native_audio(
                scope,
                request["original"].as_str().unwrap(),
                request["offer"].clone(),
            )
            .await
            .unwrap();
        let driver: SocketAddr = serde_json::from_value(request["driver"].clone()).unwrap();
        assert!(driver.ip().is_loopback());
        let io = socket().await;
        io.connect(driver).await.unwrap();
        write_ready(
            dir,
            &format!("{name}-connected"),
            &json!(io.local_addr().unwrap()),
        );
        let (probe, mut commands) = mpsc::unbounded_channel();
        let observations = std::sync::Arc::new(std::sync::Mutex::new(Observations::default()));
        let observed = observations.clone();
        let probing = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let autonomous = probing.clone();
        let task = tokio::spawn(async move {
            let mut forwarding = true;
            let mut receiving = true;
            let mut payload = [0u8; sequence::SAMPLES];
            loop {
                tokio::select! {
                    request = commands.recv() => {
                        let Some(ordinal) = request else { break };
                        // The fixture driver has died; the surviving candidate is
                        // actively exercising the same QUIC connection here.
                        let sent=peer.send_pcmu(&sequence::payload(2, ordinal)).is_ok();
                        let mut o=observed.lock().unwrap();
                        if sent { o.probes_accepted += 1; } else { o.send_rejected=true; }
                    }
                    request=io.recv(&mut payload), if forwarding => {
                        match request {
                            Ok(n) => {
                                if autonomous.load(std::sync::atomic::Ordering::Acquire) { continue; }
                                if peer.send_pcmu(&payload[..n]).is_err() {
                                    observed.lock().unwrap().send_rejected=true;
                                    forwarding=false;
                                }
                            }
                            Err(_) => forwarding=false,
                        }
                    }
                    result=peer.receive_pcmu(), if receiving => {
                        match result {
                            Ok(frame) => {
                                // The child's decoder accepts only quanta that its own
                                // driver submitted. The independent supervisor probes
                                // have a disjoint sequence and their own decoder.
                                let probe=observed.lock().unwrap().decoded(&frame);
                                if !probe && forwarding && io.send(&frame).await.is_err() {forwarding=false;}
                            }
                            Err(ClientError::Timeout) => {}
                            Err(_) => {
                                observed.lock().unwrap().receive_closed=true;
                                receiving=false;
                            }
                        }
                    }
                }
            }
        });
        Self {
            probe,
            observations,
            probing,
            task,
        }
    }
    pub(super) fn before(&self) -> usize {
        self.observations.lock().unwrap().before.len()
    }

    pub(super) async fn probe(&self, receiver: &Self, batch: usize, live: bool) -> Value {
        self.probing
            .store(true, std::sync::atomic::Ordering::Release);
        let before = self.observations.lock().unwrap().probes_accepted;
        for i in 0..PROBE_COUNT {
            self.probe
                .send(PROBE_BASE + batch * PROBE_COUNT + i)
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.probing
            .store(false, std::sync::atomic::Ordering::Release);
        tokio::time::sleep(Duration::from_millis(150)).await;
        let sent = self.observations.lock().unwrap();
        let received = receiver.observations.lock().unwrap();
        let start = PROBE_BASE + batch * PROBE_COUNT;
        let decoded = received
            .probes_seen
            .range(start..start + PROBE_COUNT)
            .count();
        if live {
            assert!(
                decoded >= 6,
                "independent D-to-B probe must decode before server death, got {decoded}"
            );
        } else {
            assert_eq!(
                decoded, 0,
                "old connection sent fresh audio across server death"
            );
        }
        json!({"probes_attempted": PROBE_COUNT, "local_send_accepted":sent.probes_accepted-before,
               "local_send_refused":sent.send_rejected,"receiver_connection_ended":received.receive_closed,
               "fresh_markers_decoded":decoded})
    }
}
impl Drop for ExternalPeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
