//! One protected HTTP/1.1 response owns authorization until the actual socket
//! closes. Hyper may copy/consume Body bytes earlier; Body EOS releases nothing.
use axum::{
    extract::connect_info::Connected,
    serve::{IncomingStream, Listener},
};
use connect_protocol::Error;
use connect_service::CanonicalHttpRecordResponse;
use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::OwnedSemaphorePermit,
    time::{Instant, Sleep},
};
use tokio_util::sync::CancellationToken;

// Finite HTTP exchanges reconnect with their original logical mutation IDs.
// Inactivity is reset only by actual bytes. A slow trickle cannot extend the
// absolute connection ceiling. Protected response authority may end earlier.
const HTTP_IDLE: std::time::Duration = std::time::Duration::from_secs(30);
const HTTP_LIFETIME: std::time::Duration = std::time::Duration::from_secs(120);
const HTTP_DRAIN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);
// A client can read nothing of a TLS record before all of it has arrived. In
// records of 16 KiB, the default, the head of a large answer waits for the
// start of its body, which takes a slow reader many seconds. One record fits
// into one ordinary TCP segment, and the head is read with the first of them.
const TLS_RECORD_BYTES: usize = 1400;

/// The physical writer retains this owner even after Hyper consumes Body bytes.
pub(super) trait ProtectedResponse: Send {
    fn status(&self) -> u16;
    fn body(&self) -> connect_protocol::Result<&[u8]>;
    fn deadline(&self) -> Instant;
    fn current(&self) -> bool;
}
impl ProtectedResponse for CanonicalHttpRecordResponse {
    fn status(&self) -> u16 {
        self.status()
    }
    fn body(&self) -> connect_protocol::Result<&[u8]> {
        self.body()
    }
    fn deadline(&self) -> Instant {
        self.deadline()
    }
    fn current(&self) -> bool {
        self.current()
    }
}
struct Held {
    response: Box<dyn ProtectedResponse>,
    _capacity: Arc<OwnedSemaphorePermit>,
}
#[derive(Default)]
struct State {
    held: Option<Held>,
    closed: bool,
    waker: Option<Waker>,
}
#[derive(Clone)]
pub(super) struct Custody {
    state: Arc<Mutex<State>>,
    cancellation: CancellationToken,
    peer_address: SocketAddr,
}
impl std::fmt::Debug for Custody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HttpSocketCustody(redacted)")
    }
}
impl Custody {
    fn new(cancellation: CancellationToken, peer_address: SocketAddr) -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            cancellation,
            peer_address,
        }
    }
    pub(super) fn peer_address(&self) -> SocketAddr {
        self.peer_address
    }
    pub(super) fn cancellation(&self) -> CancellationToken {
        self.cancellation.child_token()
    }
    pub(super) fn install<R: ProtectedResponse + 'static>(
        &self,
        response: R,
        capacity: Arc<OwnedSemaphorePermit>,
    ) -> Result<(u16, Vec<u8>), Error> {
        let mut state = self.state.lock().map_err(|_| Error::storage())?;
        if state.closed || state.held.is_some() || self.cancellation.is_cancelled() {
            return Err(Error::forbidden());
        }
        let status = response.status();
        let bytes = response.body()?.to_vec();
        state.held = Some(Held {
            response: Box::new(response),
            _capacity: capacity,
        });
        if let Some(waker) = state.waker.take() {
            waker.wake()
        }
        Ok((status, bytes))
    }
    fn close(&self) {
        self.cancellation.cancel();
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.closed = true;
            // Explicitly release even if request/ConnectInfo clones outlive IO.
            state.held.take();
            if let Some(waker) = state.waker.take() {
                waker.wake()
            }
        }
    }
}
pub(super) struct GuardedListener {
    pub(super) listener: TcpListener,
    pub(super) cancellation: CancellationToken,
    pub(super) tls: Option<Arc<rustls::ServerConfig>>,
    pub(super) handshakes: Arc<connect_service::resources::ResourceBudget>,
    pub(super) connections: Arc<connect_service::resources::ResourceBudget>,
}
/// The configuration of one HTTPS listener.
pub(super) fn https(mut config: rustls::ServerConfig) -> Arc<rustls::ServerConfig> {
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.max_fragment_size = Some(TLS_RECORD_BYTES);
    Arc::new(config)
}
type TlsStream = tokio_rustls::server::TlsStream<TcpStream>;
enum Io {
    Plain(TcpStream),
    Handshake(Pin<Box<dyn Future<Output = io::Result<TlsStream>> + Send>>),
    Tls(Box<TlsStream>),
}
pub(super) struct GuardedStream {
    stream: Io,
    custody: Custody,
    cancelled: Pin<Box<dyn Future<Output = ()> + Send>>,
    timer: Option<(Instant, Pin<Box<Sleep>>)>,
    _connection: OwnedSemaphorePermit,
    idle: Pin<Box<Sleep>>,
    lifetime: Pin<Box<Sleep>>,
    drain: Option<Pin<Box<Sleep>>>,
}
impl GuardedStream {
    fn ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Io::Handshake(future) = &mut self.stream {
            match future.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(stream)) => self.stream = Io::Tls(Box::new(stream)),
            }
        }
        Poll::Ready(Ok(()))
    }
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.idle.as_mut().poll(cx).is_ready() || self.lifetime.as_mut().poll(cx).is_ready() {
            self.custody.close();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP connection expired",
            ));
        }
        let cancelled = self.cancelled.as_mut().poll(cx).is_ready();
        if cancelled {
            // Ordinary routes may flush their cancellation result. An abandoned
            // parser/keep-alive must still wake and retire within the join bound.
            let drain = self
                .drain
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(HTTP_DRAIN_GRACE)));
            if drain.as_mut().poll(cx).is_ready() {
                self.custody.close();
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "HTTP listener draining",
                ));
            }
        }
        let mut expired = false;
        let mut state = self
            .custody
            .state
            .lock()
            .map_err(|_| io::Error::other("HTTP custody unavailable"))?;
        if let Some(held) = &state.held {
            // Protected bytes stop immediately. Other requests still need IO
            // to send their cancellation response during graceful shutdown.
            expired = cancelled;
            let deadline = held.response.deadline();
            if self.timer.as_ref().is_none_or(|(old, _)| *old != deadline) {
                self.timer = Some((deadline, Box::pin(tokio::time::sleep_until(deadline))))
            }
            if let Some((_, timer)) = &mut self.timer {
                expired |= timer.as_mut().poll(cx).is_ready()
            }
            expired |= !held.response.current();
        }
        if expired || state.closed {
            state.closed = true;
            state.held.take();
            self.custody.cancellation.cancel();
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "HTTP response authority ended",
            ));
        }
        state.waker = Some(cx.waker().clone());
        Ok(())
    }
}
impl Drop for GuardedStream {
    fn drop(&mut self) {
        self.custody.close()
    }
}
impl AsyncRead for GuardedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Err(e) = self.check(cx) {
            return Poll::Ready(Err(e));
        }
        match self.ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        let before = buffer.filled().len();
        let result = match &mut self.stream {
            Io::Plain(stream) => Pin::new(stream).poll_read(cx, buffer),
            Io::Tls(stream) => Pin::new(&mut **stream).poll_read(cx, buffer),
            Io::Handshake(_) => unreachable!("handshake readiness checked"),
        };
        if matches!(result, Poll::Ready(Ok(()))) && buffer.filled().len() > before {
            self.idle.as_mut().reset(Instant::now() + HTTP_IDLE);
        }
        result
    }
}
impl AsyncWrite for GuardedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let Err(e) = self.check(cx) {
            return Poll::Ready(Err(e));
        }
        match self.ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        let result = match &mut self.stream {
            Io::Plain(stream) => Pin::new(stream).poll_write(cx, bytes),
            Io::Tls(stream) => Pin::new(&mut **stream).poll_write(cx, bytes),
            Io::Handshake(_) => unreachable!("handshake readiness checked"),
        };
        if matches!(result, Poll::Ready(Ok(n)) if n > 0) {
            self.idle.as_mut().reset(Instant::now() + HTTP_IDLE);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Err(e) = self.check(cx) {
            return Poll::Ready(Err(e));
        }
        match self.ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        match &mut self.stream {
            Io::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Io::Tls(stream) => Pin::new(&mut **stream).poll_flush(cx),
            Io::Handshake(_) => unreachable!("handshake readiness checked"),
        }
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Keep custody until the connection driver drops this actual IO, even
        // when shutdown is pending. Rejected authority never permits more writes.
        if let Err(e) = self.check(cx) {
            return Poll::Ready(Err(e));
        }
        match self.ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        match &mut self.stream {
            Io::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Io::Tls(stream) => Pin::new(&mut **stream).poll_shutdown(cx),
            Io::Handshake(_) => unreachable!("handshake readiness checked"),
        }
    }
}
// A connection over the limit is told so: it gets one fixed 503 and is closed.
// It never reaches a route, holds no connection permit and is bounded in time.
const REFUSAL_GRACE: std::time::Duration = std::time::Duration::from_secs(2);
const REFUSAL_DRAIN_BYTES: usize = 64 * 1024;
const REFUSAL_LINE_BYTES: usize = 1024;

impl GuardedListener {
    /// Answer `capacity-exceeded` to a connection that found every
    /// connection permit taken. Each answer holds a handshake permit, so the
    /// answers in flight are bounded too; with none free the socket closes.
    fn refuse(&self, stream: TcpStream) {
        let Ok(slot) = self.handshakes.clone().try_acquire_owned() else {
            return;
        };
        let (tls, stop) = (self.tls.clone(), self.cancellation.clone());
        tokio::spawn(async move {
            let _slot = slot;
            let answer = async {
                match tls {
                    None => refusal(stream).await,
                    Some(config) => {
                        let stream = tokio_rustls::TlsAcceptor::from(config)
                            .accept(stream)
                            .await?;
                        refusal(stream).await
                    }
                }
            };
            tokio::select! {
                _ = stop.cancelled() => {}
                _ = tokio::time::timeout(REFUSAL_GRACE, answer) => {}
            }
        });
    }
}

/// The answer in the form of the route that was asked for. A client of the
/// canonical API reads no other form than its own.
fn over_the_limit(target: &str) -> Option<(axum::http::StatusCode, Vec<u8>)> {
    use connect_protocol::{canonical_discovery, canonical_http as canonical};
    let error = Error::new("capacity-exceeded", "HTTP connection limit reached");
    let path = target.split('?').next().unwrap_or_default();
    if matches!(path, "/v2/commands" | canonical_discovery::PATH)
        || path.starts_with("/v2/record-references/")
    {
        let problem = canonical::Problem::from_error(&error);
        let status = axum::http::StatusCode::from_u16(problem.code).ok()?;
        let body = serde_json::to_vec(&canonical::Rejection {
            profile: canonical::PROFILE.into(),
            problem,
        });
        return Some((status, body.ok()?));
    }
    let body = serde_json::to_vec(&connect_protocol::Response {
        profile: connect_protocol::PROFILE.into(),
        result: Err(error),
    });
    Some((axum::http::StatusCode::SERVICE_UNAVAILABLE, body.ok()?))
}

/// Read the request head, write the answer, end our side, then read what
/// the client still sends: closing over unread bytes would reset the
/// connection and could take the answer with it.
async fn refusal<S: AsyncRead + AsyncWrite + Unpin>(mut stream: S) -> io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // An HTTP/1 client treats bytes that arrive before its request as a
    // protocol fault, so answer only after the request head has been read.
    let mut sink = [0u8; 1024];
    let mut left = REFUSAL_DRAIN_BYTES;
    let mut tail = [0u8; 4];
    // The start of the request line, enough to know the route.
    let mut start = Vec::new();
    loop {
        let read = stream.read(&mut sink).await?;
        if read == 0 || read > left {
            return Ok(());
        }
        left -= read;
        start.extend_from_slice(&sink[..read.min(REFUSAL_LINE_BYTES - start.len())]);
        let mut ended = false;
        for byte in &sink[..read] {
            tail = [tail[1], tail[2], tail[3], *byte];
            ended |= tail == *b"\r\n\r\n";
        }
        if ended {
            break;
        }
    }
    let line = start
        .split(|byte| *byte == b'\r')
        .next()
        .unwrap_or_default();
    let target = std::str::from_utf8(line)
        .ok()
        .and_then(|l| l.split(' ').nth(1));
    let Some((status, body)) = over_the_limit(target.unwrap_or_default()) else {
        return Ok(());
    };
    let head = format!(
        "HTTP/1.1 {} {}\r\ncontent-type: application/json\r\ncache-control: no-store\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        status.as_u16(),
        status.canonical_reason().unwrap_or_default(),
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.shutdown().await?;
    // Let the client finish sending what it had started, within the budget,
    // so that closing does not reset the connection under the answer.
    while left > 0 {
        match stream.read(&mut sink).await? {
            0 => break,
            read => left = left.saturating_sub(read),
        }
    }
    Ok(())
}

impl Listener for GuardedListener {
    type Io = GuardedStream;
    type Addr = SocketAddr;
    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, address) = match self.listener.accept().await {
                Ok(value) => value,
                Err(_) => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            };
            let Ok(connection) = self.connections.clone().try_acquire_owned() else {
                self.refuse(stream);
                continue;
            };
            // Bound kernel output buffering per HTTP connection as well as the
            // application batch budget; stalled readers must exert backpressure.
            if socket2::SockRef::from(&stream)
                .set_send_buffer_size(16 * 1024)
                .is_err()
            {
                continue;
            }
            let stream = if let Some(config) = &self.tls {
                let Ok(slot) = self.handshakes.clone().try_acquire_owned() else {
                    continue;
                };
                let acceptor = tokio_rustls::TlsAcceptor::from(config.clone());
                Io::Handshake(Box::pin(async move {
                    let _slot = slot;
                    tokio::time::timeout(std::time::Duration::from_secs(5), acceptor.accept(stream))
                        .await
                        .map_err(|_| {
                            io::Error::new(io::ErrorKind::TimedOut, "TLS handshake expired")
                        })?
                }))
            } else {
                Io::Plain(stream)
            };
            let cancellation = self.cancellation.child_token();
            let custody = Custody::new(cancellation.clone(), address);
            return (
                GuardedStream {
                    stream,
                    custody,
                    cancelled: Box::pin(cancellation.cancelled_owned()),
                    timer: None,
                    _connection: connection,
                    idle: Box::pin(tokio::time::sleep(HTTP_IDLE)),
                    lifetime: Box::pin(tokio::time::sleep(HTTP_LIFETIME)),
                    drain: None,
                },
                address,
            );
        }
    }
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}
impl Connected<IncomingStream<'_, GuardedListener>> for Custody {
    fn connect_info(stream: IncomingStream<'_, GuardedListener>) -> Self {
        stream.io().custody.clone()
    }
}

#[cfg(test)]
mod refusal_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use connect_service::resources::ResourceBudget;
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const REQUEST: &[u8] = b"GET /v2/health HTTP/1.1\r\nHost: localhost\r\n\r\n";

    struct Served {
        address: SocketAddr,
        accepted: tokio::sync::mpsc::UnboundedReceiver<GuardedStream>,
        handshakes: Arc<ResourceBudget>,
        stop: CancellationToken,
    }
    /// The listener as the server builds it, with one connection place. What
    /// it accepts is handed to the test, which holds the place by keeping it.
    async fn serve(tls: Option<Arc<rustls::ServerConfig>>, handshakes: usize) -> Served {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handshakes = ResourceBudget::new(handshakes).unwrap();
        let stop = CancellationToken::new();
        let mut guarded = GuardedListener {
            listener,
            cancellation: stop.clone(),
            tls,
            handshakes: handshakes.clone(),
            connections: ResourceBudget::new(1).unwrap(),
        };
        let (sender, accepted) = tokio::sync::mpsc::unbounded_channel();
        let ended = stop.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = ended.cancelled() => return,
                    (io, _) = guarded.accept() => {
                        if sender.send(io).is_err() {
                            return;
                        }
                    }
                }
            }
        });
        Served {
            address,
            accepted,
            handshakes,
            stop,
        }
    }
    impl Served {
        async fn occupy(&mut self) -> (TcpStream, GuardedStream) {
            let client = TcpStream::connect(self.address).await.unwrap();
            let held = tokio::time::timeout(Duration::from_secs(2), self.accepted.recv())
                .await
                .unwrap()
                .unwrap();
            (client, held)
        }
    }
    async fn all<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
        let mut bytes = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(4), stream.read_to_end(&mut bytes))
            .await
            .unwrap();
        bytes
    }
    /// The answer this listener's routes give when their own limit is reached.
    async fn route_capacity_answer() -> (String, Vec<u8>) {
        let response = super::super::http::error(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Error::new("capacity-exceeded", "HTTP connection limit reached"),
        );
        let kind = response.headers()["content-type"]
            .to_str()
            .unwrap()
            .to_owned();
        let body = axum::body::to_bytes(response.into_body(), 65_536)
            .await
            .unwrap()
            .to_vec();
        (kind, body)
    }
    async fn assert_refusal(answer: &[u8]) {
        let text = String::from_utf8(answer.to_vec()).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        let (kind, expected) = route_capacity_answer().await;
        assert!(
            head.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{head}"
        );
        assert!(
            head.contains(&format!("content-type: {kind}\r\n")),
            "{head}"
        );
        assert!(head.contains("connection: close"), "{head}");
        assert_eq!(body.as_bytes(), expected.as_slice());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_connection_over_the_limit_is_answered_like_a_route_at_capacity() {
        let mut served = serve(None, 4).await;
        let _occupied = served.occupy().await;
        let mut over = TcpStream::connect(served.address).await.unwrap();
        over.write_all(REQUEST).await.unwrap();
        assert_refusal(&all(&mut over).await).await;
        served.stop.cancel();
    }

    /// A client of the canonical API reads only its own form of a refusal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_canonical_route_over_the_limit_is_answered_in_its_own_form() {
        use connect_protocol::canonical_http::{Problem, Rejection, PROFILE};
        let mut served = serve(None, 4).await;
        let _occupied = served.occupy().await;
        let problem = Problem::from_error(&Error::new("capacity-exceeded", "limit"));
        for (target, canonical) in [
            ("POST /v2/commands", true),
            ("GET /v2/discovery", true),
            ("GET /v2/record-references/token", true),
            ("POST /v2/commands-of-another-kind", false),
            ("POST /v1/operations", false),
        ] {
            let mut over = TcpStream::connect(served.address).await.unwrap();
            let request = format!("{target} HTTP/1.1\r\nHost: localhost\r\n\r\n");
            over.write_all(request.as_bytes()).await.unwrap();
            let answer = String::from_utf8(all(&mut over).await).unwrap();
            if !canonical {
                assert_refusal(answer.as_bytes()).await;
                continue;
            }
            let (head, body) = answer.split_once("\r\n\r\n").unwrap();
            assert!(
                head.starts_with(&format!("HTTP/1.1 {} ", problem.code)),
                "{head}"
            );
            assert!(head.contains("cache-control: no-store"), "{head}");
            let told: Rejection = serde_json::from_str(body).unwrap();
            assert_eq!(told.profile, PROFILE, "{target}");
            assert_eq!(told.problem, problem, "{target}");
        }
        served.stop.cancel();
    }

    /// No TLS record is larger than one TCP segment, so a slow reader sees
    /// the head of an answer with the first bytes that reach it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_https_answer_leaves_in_records_of_one_segment() {
        let (server, connector) = tls();
        let (near, far) = tokio::io::duplex(1024 * 1024);
        let (mut wire, tap) = tokio::io::duplex(1024 * 1024);
        let answer = tokio::spawn(async move {
            let mut stream = tokio_rustls::TlsAcceptor::from(server)
                .accept(near)
                .await
                .unwrap();
            stream.write_all(&[7; 64 * 1024]).await.unwrap();
            stream.shutdown().await.unwrap();
        });
        // Pass the bytes on to the client and keep those of the server.
        let relay = tokio::spawn(async move {
            let (mut from_server, mut to_server) = tokio::io::split(far);
            let (mut from_client, mut to_client) = tokio::io::split(&mut wire);
            let back = async {
                let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
            };
            let there = async {
                let (mut seen, mut buffer) = (Vec::new(), [0; 4096]);
                while let Ok(read @ 1..) = from_server.read(&mut buffer).await {
                    seen.extend_from_slice(&buffer[..read]);
                    if to_client.write_all(&buffer[..read]).await.is_err() {
                        break;
                    }
                }
                seen
            };
            tokio::pin!(back);
            tokio::pin!(there);
            tokio::select! { seen = &mut there => seen, _ = &mut back => there.await }
        });
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let mut client = connector.connect(name, tap).await.unwrap();
        let mut body = vec![0; 64 * 1024];
        client.read_exact(&mut body).await.unwrap();
        answer.await.unwrap();
        drop(client);
        let seen = relay.await.unwrap();
        let (mut at, mut records) = (0, 0);
        while at + 5 <= seen.len() {
            let length = usize::from(u16::from_be_bytes([seen[at + 3], seen[at + 4]]));
            assert!(length <= 1460, "a record of {length} bytes");
            at += 5 + length;
            records += 1;
        }
        assert!(records > 40, "{records}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn silent_connections_over_the_limit_end_in_time_and_a_freed_place_is_usable() {
        let mut served = serve(None, 4).await;
        let occupied = served.occupy().await;
        let start = Instant::now();
        let mut silent = Vec::new();
        for _ in 0..32 {
            silent.push(TcpStream::connect(served.address).await.unwrap());
        }
        for mut socket in silent {
            // Nothing was asked, so nothing is answered: the socket ends.
            assert!(all(&mut socket).await.is_empty());
        }
        assert!(
            start.elapsed() < REFUSAL_GRACE + Duration::from_millis(500),
            "{:?}",
            start.elapsed()
        );
        assert!(served.accepted.try_recv().is_err());
        drop(occupied);
        let _next = served.occupy().await;
        served.stop.cancel();
    }

    fn tls() -> (Arc<rustls::ServerConfig>, tokio_rustls::TlsConnector) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let pair = crate::tls::generate_local_certificate().unwrap();
        let certificate = pair.cert.der().clone();
        let key =
            rustls::pki_types::PrivateKeyDer::try_from(pair.signing_key.serialize_der()).unwrap();
        let server = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key)
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate).unwrap();
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        (
            https(server),
            tokio_rustls::TlsConnector::from(Arc::new(client)),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn over_tls_the_answer_follows_the_handshake_and_without_a_permit_the_socket_closes() {
        let (config, connector) = tls();
        let name = || rustls::pki_types::ServerName::try_from("localhost").unwrap();
        // The occupying connection keeps its place and its handshake permit
        // until it is read, so two permits leave one for an answer.
        let mut served = serve(Some(config), 2).await;
        let _occupied = served.occupy().await;
        let socket = TcpStream::connect(served.address).await.unwrap();
        let mut over = connector.connect(name(), socket).await.unwrap();
        over.write_all(REQUEST).await.unwrap();
        assert_refusal(&all(&mut over).await).await;
        // The answer gives its permit back once the client is gone. With
        // that last permit taken there is no handshake and no answer.
        drop(over);
        let taken = Instant::now();
        let _last = loop {
            if let Ok(permit) = served.handshakes.clone().try_acquire_owned() {
                break permit;
            }
            assert!(taken.elapsed() < REFUSAL_GRACE + Duration::from_millis(500));
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let socket = TcpStream::connect(served.address).await.unwrap();
        let closed =
            tokio::time::timeout(Duration::from_secs(2), connector.connect(name(), socket))
                .await
                .unwrap();
        assert!(closed.is_err());
        served.stop.cancel();
    }
}
