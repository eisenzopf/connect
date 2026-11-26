use std::{future::Future, io, net::SocketAddr, pin::Pin, sync::Arc, time::Instant};

/// An endpoint created on this runtime keeps all its Quinn drivers on it,
/// including connections accepted by a different signaling scheduler.
pub(super) struct DatagramIo(Option<tokio::runtime::Runtime>);

impl DatagramIo {
    pub(super) fn start() -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("connect-quic-io")
            .enable_all()
            .build()?;
        Ok(Self(Some(runtime)))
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
        let quinn_runtime = Arc::new(BoundQuinnRuntime(runtime.handle().clone()));
        quinn::Endpoint::new(
            quinn::EndpointConfig::default(),
            Some(config),
            std::net::UdpSocket::bind(address)?,
            quinn_runtime,
        )
    }

    pub(super) async fn join(&mut self) -> io::Result<()> {
        let runtime = self.0.take().expect("original canonical datagram owner");
        tokio::task::spawn_blocking(move || drop(runtime))
            .await
            .map_err(io::Error::other)
    }
}

impl Drop for DatagramIo {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

#[derive(Debug)]
struct BoundQuinnRuntime(tokio::runtime::Handle);

impl quinn::Runtime for BoundQuinnRuntime {
    fn new_timer(&self, when: Instant) -> Pin<Box<dyn quinn::AsyncTimer>> {
        let _entered = self.0.enter();
        quinn::TokioRuntime.new_timer(when)
    }

    fn spawn(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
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
    use quinn::{Endpoint, ServerConfig, TransportConfig};
    use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
    use std::{
        net::SocketAddr,
        sync::{mpsc, Arc},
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
}
