use std::{future::Future, io, net::SocketAddr, pin::Pin, sync::Arc, time::Instant};

/// An endpoint created on this runtime keeps all its Quinn drivers on it,
/// including connections accepted by a different signaling scheduler.
pub(super) struct DatagramIo(
    Option<tokio::runtime::Runtime>,
    #[cfg(test)] Option<tracing::Dispatch>,
);

impl DatagramIo {
    pub(super) fn start() -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("connect-quic-io")
            .enable_all()
            .build()?;
        Ok(Self(
            Some(runtime),
            #[cfg(test)]
            None,
        ))
    }

    pub(super) fn bind(
        &self,
        address: SocketAddr,
        tls: rustls::ServerConfig,
        transport: quinn::TransportConfig,
    ) -> io::Result<quinn::Endpoint> {
        let crypto =
            quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(io::Error::other)?;
        let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
        config.transport_config(Arc::new(transport));
        let runtime = self.0.as_ref().expect("live canonical datagram owner");
        let quinn_runtime = Arc::new(BoundQuinnRuntime(
            runtime.handle().clone(),
            #[cfg(test)]
            self.1.clone(),
        ));
        quinn::Endpoint::new(
            quinn::EndpointConfig::default(),
            Some(config),
            std::net::UdpSocket::bind(address)?,
            quinn_runtime,
        )
    }

    pub(super) async fn join(&mut self) -> io::Result<()> {
        let runtime = self.0.take().expect("original canonical datagram owner");
        connect_service::runtime_join::join(runtime)
            .await
            .map_err(io::Error::other)
    }

    /// An owner that is dropped cannot wait, but its peers must still be told.
    /// The closes already queued on the endpoint leave through this runtime, so
    /// it outlives the owner until they are out, and never longer than the cap.
    pub(super) fn finish_closing(&mut self, endpoint: quinn::Endpoint) {
        let Some(runtime) = self.0.take() else { return };
        // A failed spawn drops the closure and with it the runtime, which may
        // not happen inside an async context; keep a handle to take it back.
        let owned = Arc::new(std::sync::Mutex::new(Some(runtime)));
        let worker = owned.clone();
        let take = |owned: &std::sync::Mutex<Option<tokio::runtime::Runtime>>| {
            owned.lock().unwrap_or_else(|e| e.into_inner()).take()
        };
        let spawned = std::thread::Builder::new()
            .name("connect-quic-close".into())
            .spawn(move || {
                let Some(runtime) = take(&worker) else { return };
                runtime.block_on(async {
                    let _ = tokio::time::timeout(CLOSE_FLUSH, endpoint.wait_idle()).await;
                });
                runtime.shutdown_background();
            });
        if spawned.is_err() {
            if let Some(runtime) = take(&owned) {
                runtime.shutdown_background();
            }
        }
    }
}

/// Longest time a dropped server's socket stays open to say goodbye.
const CLOSE_FLUSH: std::time::Duration = std::time::Duration::from_millis(500);

impl Drop for DatagramIo {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

#[derive(Debug)]
struct BoundQuinnRuntime(
    tokio::runtime::Handle,
    #[cfg(test)] Option<tracing::Dispatch>,
);

impl quinn::Runtime for BoundQuinnRuntime {
    fn new_timer(&self, when: Instant) -> Pin<Box<dyn quinn::AsyncTimer>> {
        let _entered = self.0.enter();
        quinn::TokioRuntime.new_timer(when)
    }

    fn spawn(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        #[cfg(test)]
        if let Some(dispatch) = &self.1 {
            use tracing::instrument::WithSubscriber;
            self.0.spawn(future.with_subscriber(dispatch.clone()));
            return;
        }
        self.0.spawn(future);
    }

    fn wrap_udp_socket(
        &self,
        socket: std::net::UdpSocket,
    ) -> io::Result<Arc<dyn quinn::AsyncUdpSocket>> {
        let _entered = self.0.enter();
        quinn::TokioRuntime.wrap_udp_socket(socket)
    }
}

#[cfg(test)]
mod regression {
    use super::DatagramIo;
    use crate::cli::media_diagnostics;
    use quinn::{Endpoint, ServerConfig, TransportConfig};
    use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
    use std::{
        io::{self, Write},
        net::SocketAddr,
        sync::{mpsc, Arc, Mutex},
        time::{Duration, Instant},
    };
    use tokio::runtime::{Builder, Runtime};

    fn rt(name: &str) -> Runtime {
        Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name(name)
            .enable_all()
            .build()
            .unwrap()
    }

    fn make_native_server(io: Option<&DatagramIo>) -> (Endpoint, CertificateDer<'static>) {
        let local = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let certificate = local.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(local.signing_key.serialize_der()).into();
        let mut transport = TransportConfig::default();
        transport.datagram_receive_buffer_size(Some(64 * 1024));
        transport.datagram_send_buffer_size(64 * 1024);
        let address: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let endpoint = if let Some(io) = io {
            let tls = rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![certificate.clone()], key)
                .unwrap();
            io.bind(address, tls, transport)
        } else {
            let mut config =
                ServerConfig::with_single_cert(vec![certificate.clone()], key).unwrap();
            config.transport_config(Arc::new(transport));
            Endpoint::server(config, address)
        };
        (endpoint.unwrap(), certificate)
    }

    fn with_original_driver(independent_socket: bool) -> bool {
        let control = rt("original-signaling");
        let socket = independent_socket.then(|| DatagramIo::start().unwrap());
        let media = rt("separate-application-media");
        let client = rt("fixture-client");
        let (server, certificate) = {
            let _entered = control.enter();
            make_native_server(socket.as_ref())
        };
        let accepting = server.clone();
        // The accept stays on signaling. Quinn's connection driver must still
        // use its original endpoint's bound executor.
        let accept = control.spawn(async move { accepting.accept().await.unwrap().await.unwrap() });
        let address = server.local_addr().unwrap();
        let (dial, peer) = client.block_on(async move {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(certificate).unwrap();
            let mut dial = Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
            dial.set_default_client_config(
                quinn::ClientConfig::with_root_certificates(Arc::new(roots)).unwrap(),
            );
            let peer = dial.connect(address, "localhost").unwrap().await.unwrap();
            (dial, peer)
        });
        let original = media.block_on(accept).unwrap();
        let echo_connection = original.clone();
        let reader = media.spawn(async move {
            for _ in 0..2 {
                let next = echo_connection.read_datagram().await.unwrap();
                echo_connection.send_datagram(next).unwrap();
            }
        });
        let warm = b"warm";
        let probe = b"original synthetic media during non-yielding control";
        client.block_on(async {
            peer.send_datagram(warm.as_slice().into()).unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), peer.read_datagram())
                    .await
                    .unwrap()
                    .unwrap()
                    .as_ref(),
                warm
            );
        });
        let (signaling_entered, entered) = mpsc::sync_channel(1);
        let (release, release_wait) = mpsc::sync_channel(1);
        let busy = control.spawn(async move {
            signaling_entered.send(()).unwrap();
            release_wait.recv_timeout(Duration::from_secs(2)).unwrap();
        });
        entered.recv_timeout(Duration::from_secs(1)).unwrap();
        let start = Instant::now();
        let received = client.block_on(async {
            peer.send_datagram(probe.as_slice().into()).unwrap();
            tokio::time::timeout(Duration::from_millis(200), peer.read_datagram()).await
        });
        let progressed = match received {
            Ok(Ok(bytes)) => {
                assert_eq!(bytes.as_ref(), probe);
                true
            }
            Err(_) => false,
            Ok(Err(error)) => panic!("original QUIC closed before test: {error}"),
        };
        eprintln!(
            "independent_socket={independent_socket} reply_while_signaling_busy={progressed} elapsed_us={}",
            start.elapsed().as_micros()
        );
        release.send(()).unwrap();
        media.block_on(busy).unwrap();
        if !progressed {
            client.block_on(async {
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(1), peer.read_datagram())
                        .await
                        .unwrap()
                        .unwrap()
                        .as_ref(),
                    probe
                );
            });
        }
        media.block_on(reader).unwrap();
        server.close(0u32.into(), b"local control done");
        dial.close(0u32.into(), b"local control done");
        drop(original);
        client.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), server.wait_idle())
                .await
                .unwrap();
            if let Some(mut socket) = socket {
                socket.join().await.unwrap();
            }
        });
        drop(server);
        if independent_socket {
            assert!(std::net::UdpSocket::bind(address).is_ok());
        }
        drop(control);
        assert!(std::net::UdpSocket::bind(address).is_ok());
        progressed
    }

    #[test]
    fn application_media_reader_alone_cannot_keep_the_shared_quinn_driver_moving() {
        assert!(!with_original_driver(false));
    }

    #[test]
    fn original_quinn_driver_and_application_media_survive_non_yielding_control() {
        assert!(with_original_driver(true));
    }

    #[derive(Clone)]
    struct RetirementSink {
        entered: mpsc::SyncSender<String>,
        release: Arc<Mutex<mpsc::Receiver<()>>>,
        retired: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Write for RetirementSink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            use std::sync::atomic::Ordering::AcqRel;
            if String::from_utf8_lossy(bytes).contains("QUIC datagram queue retired")
                && !self.retired.swap(true, AcqRel)
            {
                let thread = std::thread::current();
                self.entered.send(thread.name().unwrap().into()).unwrap();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap();
            }
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn sibling_wire_during_retirement_report(buffered: bool) -> (String, bool) {
        let (report_entered, entered) = mpsc::sync_channel(1);
        let (release_report, release) = mpsc::sync_channel(1);
        let sink = RetirementSink {
            entered: report_entered,
            release: Arc::new(Mutex::new(release)),
            retired: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let filter = || tracing_subscriber::EnvFilter::new("off,quinn_proto::datagram_queue=debug");
        let (dispatch, _reporter) = if buffered {
            let (output, reporter) = media_diagnostics::buffered(sink, 8).unwrap();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_env_filter(filter())
                .with_writer(output)
                .finish();
            (tracing::Dispatch::new(subscriber), Some(reporter))
        } else {
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_env_filter(filter())
                .with_writer(move || sink.clone())
                .finish();
            (tracing::Dispatch::new(subscriber), None)
        };
        let mut socket = DatagramIo::start().unwrap();
        socket.1 = Some(dispatch);
        let control = rt("fixture-quinn-retirement-control");
        let client = rt("fixture-quinn-retirement-client");
        let (server, certificate) = make_native_server(Some(&socket));
        let accepting = server.clone();
        let accept = control.spawn(async move {
            let sibling = accepting.accept().await.unwrap().await.unwrap();
            let retiring = accepting.accept().await.unwrap().await.unwrap();
            (sibling, retiring)
        });
        let address = server.local_addr().unwrap();
        let (dial, peer, retiring_peer) = client.block_on(async move {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(certificate).unwrap();
            let mut dial = Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
            dial.set_default_client_config(
                quinn::ClientConfig::with_root_certificates(Arc::new(roots)).unwrap(),
            );
            let peer = dial.connect(address, "localhost").unwrap().await.unwrap();
            let retiring = dial.connect(address, "localhost").unwrap().await.unwrap();
            (dial, peer, retiring)
        });
        let (sibling, retiring) = control.block_on(accept).unwrap();

        sibling.send_datagram(b"warm".as_slice().into()).unwrap();
        client.block_on(async {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), peer.read_datagram())
                    .await
                    .unwrap()
                    .unwrap()
                    .as_ref(),
                b"warm"
            );
        });
        retiring.close(0u32.into(), b"retire only this original connection");
        drop(retiring);
        let reporter_thread = entered.recv_timeout(Duration::from_secs(2)).unwrap();
        let marker = b"independent peer egress during original Quinn retirement";
        // Admission into Quinn's sibling queue must succeed in both cases.
        // The asynchronous receive proves whether actual UDP kept moving.
        let accepted = sibling.send_datagram(marker.as_slice().into());
        let received = client.block_on(async {
            tokio::time::timeout(Duration::from_millis(200), peer.read_datagram()).await
        });
        release_report.send(()).unwrap();
        accepted.unwrap();
        let progressed = match received {
            Ok(Ok(bytes)) => {
                assert_eq!(bytes.as_ref(), marker);
                true
            }
            Ok(Err(error)) => panic!("sibling closed while retiring another peer: {error}"),
            Err(_) => {
                // A shared driver's logging stall must be recoverable after
                // releasing the original sink. Do not resubmit the datagram.
                client.block_on(async {
                    assert_eq!(
                        tokio::time::timeout(Duration::from_secs(1), peer.read_datagram())
                            .await
                            .unwrap()
                            .unwrap()
                            .as_ref(),
                        marker
                    );
                });
                false
            }
        };
        server.close(0u32.into(), b"fixture done");
        dial.close(0u32.into(), b"fixture done");
        drop((sibling, peer, retiring_peer));
        client.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), server.wait_idle())
                .await
                .unwrap();
            socket.join().await.unwrap();
        });
        (reporter_thread, progressed)
    }

    #[test]
    fn an_inline_quinn_retirement_sink_can_suspend_a_sibling_wire() {
        assert_eq!(
            sibling_wire_during_retirement_report(false),
            ("connect-quic-io".into(), false)
        );
    }

    #[test]
    fn buffered_quinn_retirement_diagnostics_cannot_suspend_a_sibling_wire() {
        assert_eq!(
            sibling_wire_during_retirement_report(true),
            ("connect-media-diagnostics".into(), true)
        );
    }
}
