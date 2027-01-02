//! One encoded original across definite local queue exclusion, never a new send.
use super::*;
use std::future::Future;
use std::task::{Context, Poll};
pub(super) struct Encoded {
    bytes: Vec<u8>,
    sequence: u32,
    route: Arc<media_routes::Route>,
}
impl Encoded {
    pub(super) fn capture(
        routes: &media_routes::Routes,
        key: &streams::StreamKey,
        packet: &MediaPacket,
    ) -> Result<Self> {
        let route = routes.get_for_packet_send(key)?;
        route
            .generation
            .ok_or_else(|| Error::media(ErrorKind::Protocol, false))?;
        let (bytes, sequence) = media::encode(&route.binding, packet)?;
        Ok(Self {
            bytes,
            sequence,
            route,
        })
    }
}
/// A local transport submission that the transport itself wakes when queue
/// capacity returns or the connection ends. Pending leaves nothing enqueued.
pub(super) trait Submission {
    fn poll_submit(&mut self, cx: &mut Context<'_>) -> Poll<crate::Result<()>>;
}
impl Submission for crate::canonical::NativeSubmission<'_> {
    fn poll_submit(&mut self, cx: &mut Context<'_>) -> Poll<crate::Result<()>> {
        crate::canonical::NativeSubmission::poll_submit(self, cx)
    }
}
/// One encoded original waiting for definite local admission. Its bytes and
/// datagram sequence were fixed at capture; a wait never re-encodes them.
pub(super) struct Pending<S> {
    command: MediaCommand,
    capacity: Option<S>,
}
fn require_current(command: &MediaCommand, stop: &CancellationToken) -> Result<()> {
    if command.reply.is_closed() || command.signal.is_cancelled() || stop.is_cancelled() {
        return Err(Error::media(ErrorKind::Cancelled, false));
    }
    if tokio::time::Instant::now() >= command.expires {
        return Err(Error::media(ErrorKind::Deadline, false));
    }
    Ok(())
}
fn refused(error: crate::ClientError) -> Error {
    Error::media(Error::transport(error, None).kind, false)
}
impl<S: Submission> Pending<S> {
    pub(super) fn new(command: MediaCommand) -> Self {
        Self {
            command,
            capacity: None,
        }
    }
    /// One attempt under the route's delivery guard. Opening the submission
    /// arms the transport's capacity listener before its first enqueue try.
    fn poll_admit(
        &mut self,
        cx: &mut Context<'_>,
        stop: &CancellationToken,
        open: &mut impl FnMut(&[u8]) -> crate::Result<S>,
    ) -> Poll<Result<LocalMediaSubmission>> {
        let Self { command, capacity } = self;
        if let Err(error) = require_current(command, stop) {
            return Poll::Ready(Err(error));
        }
        let MediaSend::Packet(encoded) = &command.packet else {
            return Poll::Ready(Err(Error::media(ErrorKind::Protocol, false)));
        };
        let result = encoded.route.deliver(|| {
            require_current(command, stop)?;
            let submission = match capacity {
                Some(submission) => submission,
                None => capacity.insert(open(&encoded.bytes).map_err(refused)?),
            };
            match submission.poll_submit(cx) {
                Poll::Ready(Ok(())) => Ok(Some(LocalMediaSubmission {
                    datagram_sequence: encoded.sequence,
                })),
                Poll::Ready(Err(error)) => Err(refused(error)),
                Poll::Pending => Ok(None),
            }
        });
        match result {
            Ok(Some(value)) => Poll::Ready(Ok(value)),
            Ok(None) => Poll::Pending,
            Err(error) => Poll::Ready(Err(error)),
        }
    }
    /// Park until the transport reports capacity, the route retires, the
    /// caller cancels or abandons its reply, the media child stops, or the
    /// original deadline passes. Every wake source is armed before the first
    /// attempt, so a change during an attempt resumes immediately.
    pub(super) async fn admit(
        &mut self,
        stop: &CancellationToken,
        mut open: impl FnMut(&[u8]) -> crate::Result<S>,
    ) -> Result<LocalMediaSubmission> {
        let MediaSend::Packet(encoded) = &self.command.packet else {
            return Err(Error::media(ErrorKind::Protocol, false));
        };
        let mut retired = std::pin::pin!(encoded.route.retirement());
        let mut cancelled = std::pin::pin!(self.command.signal.clone().cancelled_owned());
        let mut stopped = std::pin::pin!(stop.clone().cancelled_owned());
        let mut expired = std::pin::pin!(tokio::time::sleep_until(self.command.expires));
        std::future::poll_fn(|cx| {
            let _ = retired.as_mut().poll(cx);
            let _ = cancelled.as_mut().poll(cx);
            let _ = stopped.as_mut().poll(cx);
            let _ = self.command.reply.poll_closed(cx);
            if expired.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(Error::media(ErrorKind::Deadline, false)));
            }
            self.poll_admit(cx, stop, &mut open)
        })
        .await
    }
    pub(super) fn finish(self, result: Result<LocalMediaSubmission>) {
        let _ = self.command.reply.send(result);
    }
}
pub(super) fn same_binding(a: &media::Binding, b: &media::Binding) -> bool {
    a.clock == b.clock
        && a.stream.id == b.stream.id
        && a.stream.medium == b.stream.medium
        && a.stream.direction == b.stream.direction
        && a.stream.codec == b.stream.codec
        && a.stream.stream_local_id == b.stream.stream_local_id
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{atomic::AtomicUsize, Mutex};
    fn fixture() -> (streams::StreamKey, Mutex<NativeCache>, media::Inbox) {
        let key = streams::StreamKey {
            conversation_id: "room".parse().unwrap(),
            session_id: "session".parse().unwrap(),
            connection_id: "connection".parse().unwrap(),
            stream_id: "audio".parse().unwrap(),
        };
        let revision = StreamRevision::try_from(1).unwrap();
        let entry = NativeConnection {
            session: key.session_id.clone(),
            conversation: key.conversation_id.clone(),
            selected: NativeNegotiation {
                video_feedback: Default::default(),
                source_clock: true,
                stream_revision: revision,
                streams: vec![NegotiatedStream {
                    id: key.stream_id.clone(),
                    medium: Medium::Audio,
                    direction: Direction::Sendrecv,
                    codec: serde_json::json!({"name":"opus","params":{"payload_type":111,"sample_rate":48000,"channels":1}}),
                    stream_local_id: Some(7),
                }],
            },
            ended: false,
            known_revision: revision,
            participant: "local".parse().unwrap(),
            wire_handles: [(key.stream_id.clone(), 7)].into(),
            local_capabilities: serde_json::json!({}),
            server_capabilities: serde_json::json!({}),
            reserved_handles: [7].into(),
            generations: [(key.stream_id.clone(), 1)].into(),
            prepared: None,
            gates: Default::default(),
            selectors: Default::default(),
            reconciliation: None,
            routing_waiters: Default::default(),
        };
        let inbox = media::Inbox::default();
        inbox.routes.publish(&key.connection_id, &entry);
        (
            key.clone(),
            Mutex::new([(key.connection_id.clone(), entry)].into()),
            inbox,
        )
    }
    /// A submission with one fixed outcome; `None` stays blocked forever.
    struct Fixed(Option<crate::Result<()>>);
    impl Submission for Fixed {
        fn poll_submit(&mut self, _: &mut Context<'_>) -> Poll<crate::Result<()>> {
            self.0.take().map_or(Poll::Pending, Poll::Ready)
        }
    }
    /// A transport queue that is full until `release`, which wakes exactly the
    /// registered waiter, like the transport's own capacity notice.
    #[derive(Clone, Default)]
    struct Queue(Arc<Mutex<QueueState>>);
    #[derive(Default)]
    struct QueueState {
        open: bool,
        attempts: usize,
        opened: usize,
        waker: Option<std::task::Waker>,
        submitted: Vec<Vec<u8>>,
    }
    struct Blocked {
        queue: Queue,
        bytes: Vec<u8>,
        during_attempt: Option<Box<dyn FnOnce() + Send>>,
    }
    impl Submission for Blocked {
        fn poll_submit(&mut self, cx: &mut Context<'_>) -> Poll<crate::Result<()>> {
            let mut state = self.queue.0.lock().unwrap();
            state.attempts += 1;
            if state.open {
                state.submitted.push(self.bytes.clone());
                return Poll::Ready(Ok(()));
            }
            state.waker = Some(cx.waker().clone());
            drop(state);
            if let Some(change) = self.during_attempt.take() {
                change();
            }
            Poll::Pending
        }
    }
    impl Queue {
        fn open(&self, bytes: &[u8]) -> crate::Result<Blocked> {
            self.0.lock().unwrap().opened += 1;
            Ok(Blocked {
                queue: self.clone(),
                bytes: bytes.to_vec(),
                during_attempt: None,
            })
        }
        fn release(&self) {
            let waker = {
                let mut state = self.0.lock().unwrap();
                state.open = true;
                state.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
        fn counts(&self) -> (usize, usize, usize) {
            let state = self.0.lock().unwrap();
            (state.opened, state.attempts, state.submitted.len())
        }
    }
    /// One attempt without a wake registration, as a synchronous probe.
    fn once<S: Submission>(
        pending: &mut Pending<S>,
        stop: &CancellationToken,
        mut open: impl FnMut(&[u8]) -> crate::Result<S>,
    ) -> Result<Option<LocalMediaSubmission>> {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        match pending.poll_admit(&mut cx, stop, &mut open) {
            Poll::Ready(result) => result.map(Some),
            Poll::Pending => Ok(None),
        }
    }
    fn pending<S: Submission>(
        key: &streams::StreamKey,
        routes: &media_routes::Routes,
        until: tokio::time::Instant,
    ) -> (Pending<S>, oneshot::Receiver<Result<LocalMediaSubmission>>) {
        let mut raw = vec![0x80, 111, 0, 42];
        raw.extend_from_slice(&960u32.to_be_bytes());
        raw.extend_from_slice(&41u32.to_be_bytes());
        raw.extend_from_slice(&[0xf8, 0xff, 0xfe]);
        let packet = MediaPacket::Rtp(RtpPacket::new(99, raw).unwrap());
        let encoded = Encoded::capture(routes, key, &packet).unwrap();
        let (reply, response) = oneshot::channel();
        (
            Pending::new(MediaCommand {
                packet: MediaSend::Packet(encoded),
                expires: until,
                signal: CancellationToken::new(),
                reply,
            }),
            response,
        )
    }
    #[tokio::test(start_paused = true)]
    async fn parked_original_wakes_on_transport_capacity_without_a_retry_timer() {
        let (key, cache, inbox) = fixture();
        let stop = CancellationToken::new();
        let began = tokio::time::Instant::now();
        let (mut pending, response) = pending(&key, &inbox.routes, began + Duration::from_secs(1));
        let MediaSend::Packet(encoded) = &pending.command.packet else {
            unreachable!()
        };
        let original = encoded.bytes.clone();
        let pointer = encoded.bytes.as_ptr() as usize;
        let sequence = encoded.sequence;
        let queue = Queue::default();
        let opener = queue.clone();
        let admission = tokio::spawn(async move {
            let result = pending
                .admit(&stop, |bytes| {
                    // The encoded original itself reaches the transport.
                    assert_eq!(bytes.as_ptr() as usize, pointer);
                    opener.open(bytes)
                })
                .await;
            (pending, result)
        });
        // Paused time auto-advances whenever every task is idle. A parked
        // original must make no further attempt across that idle interval.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(queue.counts(), (1, 1, 0), "idle wake retried the original");
        assert!(
            cache.try_lock().is_ok(),
            "no metadata lock may survive local capacity wait"
        );
        let released = tokio::time::Instant::now();
        queue.release();
        let (pending, result) = admission.await.unwrap();
        let done = result.unwrap();
        assert_eq!(
            tokio::time::Instant::now(),
            released,
            "capacity wake was delayed"
        );
        assert_eq!(done.datagram_sequence, sequence);
        assert_eq!(queue.counts(), (1, 2, 1));
        assert_eq!(queue.0.lock().unwrap().submitted[0], original);
        pending.finish(Ok(done)); // Consumes the original; no submitted retry.
        assert_eq!(response.await.unwrap().unwrap().datagram_sequence, 99);
    }
    #[tokio::test(start_paused = true)]
    async fn route_retirement_wakes_a_parked_original_with_a_definite_refusal() {
        let (key, cache, inbox) = fixture();
        let stop = CancellationToken::new();
        let began = tokio::time::Instant::now();
        let (mut pending, _response) = pending(&key, &inbox.routes, began + Duration::from_secs(1));
        let queue = Queue::default();
        let opener = queue.clone();
        let inbox = Arc::new(inbox);
        let admission =
            tokio::spawn(async move { pending.admit(&stop, |bytes| opener.open(bytes)).await });
        tokio::task::yield_now().await;
        assert_eq!(queue.counts(), (1, 1, 0));
        let retired = tokio::time::Instant::now();
        {
            let mut entries = cache.lock().unwrap();
            let entry = entries.get_mut(&key.connection_id).unwrap();
            entry.ended = true;
            inbox.routes.publish(&key.connection_id, entry);
        }
        let error = admission.await.unwrap().unwrap_err();
        assert_eq!(
            tokio::time::Instant::now(),
            retired,
            "retirement wake was delayed"
        );
        assert_eq!(error.kind, ErrorKind::ResyncRequired);
        assert_eq!(error.certainty, Certainty::NotSubmitted);
        assert_eq!(queue.counts(), (1, 1, 0), "retired route reached enqueue");
    }
    #[tokio::test(start_paused = true)]
    async fn cancellation_abandonment_stop_and_deadline_end_a_parked_original() {
        for case in 0..4 {
            let (key, _cache, inbox) = fixture();
            let stop = CancellationToken::new();
            let began = tokio::time::Instant::now();
            let (mut pending, response) =
                pending(&key, &inbox.routes, began + Duration::from_secs(1));
            let signal = pending.command.signal.clone();
            let queue = Queue::default();
            let opener = queue.clone();
            let child = stop.clone();
            let admission =
                tokio::spawn(
                    async move { pending.admit(&child, |bytes| opener.open(bytes)).await },
                );
            tokio::task::yield_now().await;
            let changed = tokio::time::Instant::now();
            match case {
                0 => signal.cancel(),
                1 => drop(response),
                2 => stop.cancel(),
                _ => {}
            }
            let error = admission.await.unwrap().unwrap_err();
            if case == 3 {
                assert_eq!(error.kind, ErrorKind::Deadline);
                assert_eq!(tokio::time::Instant::now(), began + Duration::from_secs(1));
            } else {
                assert_eq!(error.kind, ErrorKind::Cancelled);
                assert_eq!(
                    tokio::time::Instant::now(),
                    changed,
                    "case {case} wake delayed"
                );
            }
            assert_eq!(error.certainty, Certainty::NotSubmitted);
            assert_eq!(queue.counts(), (1, 1, 0), "case {case} retried or enqueued");
        }
    }
    #[tokio::test(start_paused = true)]
    async fn a_change_during_the_blocked_attempt_is_not_lost_before_parking() {
        let (key, _cache, inbox) = fixture();
        let stop = CancellationToken::new();
        let began = tokio::time::Instant::now();
        let (mut pending, _response) = pending(&key, &inbox.routes, began + Duration::from_secs(1));
        let signal = pending.command.signal.clone();
        let queue = Queue::default();
        let opener = queue.clone();
        let error = pending
            .admit(&stop, move |bytes| {
                let mut blocked = opener.open(bytes)?;
                // Cancelled after the refused attempt, before the waiter parks.
                let signal = signal.clone();
                blocked.during_attempt = Some(Box::new(move || signal.cancel()));
                Ok(blocked)
            })
            .await
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Cancelled);
        assert_eq!(tokio::time::Instant::now(), began, "armed change was lost");
        assert_eq!(queue.counts(), (1, 1, 0));
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn node_helper_sends_and_receives_rtp_while_control_writers_are_held() {
        let (key, cache, inbox) = fixture();
        {
            let control = cache.lock().unwrap();
            let selected = &control[&key.connection_id].selected;
            inbox
                .install(
                    &key.conversation_id,
                    &key.session_id,
                    &key.connection_id,
                    selected,
                )
                .unwrap();
        }
        let (requests, _control_rx) = mpsc::channel(1);
        let (media_requests, mut media_rx) = mpsc::channel(2);
        let inbox = Arc::new(inbox);
        let client = Client {
            shared: Arc::new(Shared {
                authority_expires: chrono::Utc::now() + chrono::Duration::hours(1),
                invitations: Default::default(),
                operations: Default::default(),
                offers: Default::default(),
                data: Default::default(),
                requests,
                stop: CancellationToken::new(),
                closed: Default::default(),
                slots: Arc::new(Semaphore::new(1)),
                abandoned: Default::default(),
                native: Arc::new(cache),
                media: inbox.clone(),
                records: crate::canonical::records::RecordDownload::for_test(),
                media_requests,
                task: tokio::sync::Mutex::new(None),
            }),
            tenant_id: "tenant".parse().unwrap(),
            native_video_feedback: false,
            application: None,
        };
        use crate::sdk::helper::{
            media::execute_packet_for_test,
            media_ipc::{Frame, Kind},
        };
        let binding = serde_json::json!({
            "conversation_id": key.conversation_id,
            "session_id": key.session_id,
            "connection_id": key.connection_id
        });
        let wire = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let destination = peer.local_addr().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let (held, entered) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let controls = client.shared.clone();
        let lock_holder = std::thread::spawn(move || {
            let _native = controls.native.lock().unwrap();
            let _directory = controls.media.hold_route_writer();
            held.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(3)).is_ok()
        });
        entered.recv_timeout(Duration::from_secs(1)).unwrap();
        let transport = tokio::spawn(async move {
            let mut original = Pending::new(media_rx.recv().await.unwrap());
            let result = once(&mut original, &CancellationToken::new(), |bytes| {
                assert_eq!(wire.send_to(bytes, destination).unwrap(), bytes.len());
                Ok(Fixed(Some(Ok(()))))
            })
            .unwrap()
            .unwrap();
            original.finish(Ok(result));
            let mut bytes = [0; 256];
            let count = peer.recv(&mut bytes).unwrap();
            inbox.push(bytes[..count].to_vec()).unwrap();
        });
        let raw = vec![
            0x80, 111, 0, 42, 0, 0, 3, 192, 0, 0, 0, 41, 0xf8, 0xff, 0xfe,
        ];
        let request = |id, action, payload| {
            let mut command = serde_json::json!({
                "action": action,
                "binding": binding,
                "stream_id": key.stream_id
            });
            if action == "send_rtp" {
                command["datagram_sequence"] = serde_json::json!(99);
            }
            Frame {
                kind: Kind::Request,
                request_id: id,
                metadata: serde_json::to_vec(
                    &serde_json::json!({"timeout_ms": 1000, "command": command}),
                )
                .unwrap(),
                payload,
            }
        };
        let submitted =
            execute_packet_for_test(client.clone(), request(1, "send_rtp", raw.clone())).await;
        assert_eq!(submitted.kind, Kind::Response);
        let submitted: serde_json::Value = serde_json::from_slice(&submitted.metadata).unwrap();
        assert_eq!(submitted["datagram_sequence"], 99);
        assert_eq!(submitted["boundary"], "local-media-queue");
        let received = execute_packet_for_test(client, request(2, "receive", Vec::new())).await;
        assert_eq!(received.kind, Kind::Packet);
        assert_eq!(received.payload, raw);
        let received: serde_json::Value = serde_json::from_slice(&received.metadata).unwrap();
        assert_eq!(received["packet"]["datagram_sequence"], 99);
        transport.await.unwrap();
        release.send(()).unwrap();
        assert!(
            lock_holder.join().unwrap(),
            "delivery reached the transport only after the control hold expired"
        );
    }
    #[test]
    fn expiration_and_cancellation_prevent_enqueue_even_on_a_live_route() {
        for cancel in [false, true] {
            let (key, _cache, inbox) = fixture();
            let now = tokio::time::Instant::now();
            let deadline = if cancel {
                now + Duration::from_secs(1)
            } else {
                now
            };
            let (mut original, _reply) = pending::<Fixed>(&key, &inbox.routes, deadline);
            if cancel {
                original.command.signal.cancel();
            }
            let error = once(&mut original, &CancellationToken::new(), |_| {
                panic!("expired/cancelled original reached enqueue")
            })
            .err()
            .unwrap();
            assert_eq!(
                error.kind,
                if cancel {
                    ErrorKind::Cancelled
                } else {
                    ErrorKind::Deadline
                }
            );
            assert_eq!(error.certainty, Certainty::NotSubmitted);
        }
    }
    #[test]
    fn pending_binding_changes_and_noncapacity_errors_are_terminal_without_reexecution() {
        for changed in [0, 1, 2, 3] {
            let (key, cache, inbox) = fixture();
            let stop = CancellationToken::new();
            let (mut pending, _response) = pending(
                &key,
                &inbox.routes,
                tokio::time::Instant::now() + Duration::from_secs(1),
            );
            {
                let mut entries = cache.lock().unwrap();
                let entry = entries.get_mut(&key.connection_id).unwrap();
                match changed {
                    0 => entry.ended = true,
                    1 => {
                        entry.generations.insert(key.stream_id.clone(), 2);
                    }
                    2 => entry.selected.streams[0].stream_local_id = Some(8),
                    _ => entry.selected.streams[0].direction = Direction::Recvonly,
                }
                inbox.routes.publish(&key.connection_id, entry);
            }
            if changed != 0 {
                let mut unknown = key.clone();
                unknown.stream_id = "foreign-stream".parse().unwrap();
                let error = inbox.routes.get_for_receive(&unknown).err().unwrap();
                assert_eq!(error.kind, ErrorKind::Unsupported);
            } else {
                let error = inbox.routes.get_for_packet_send(&key).err().unwrap();
                assert_eq!(error.kind, ErrorKind::ResyncRequired);
                assert_eq!(error.certainty, Certainty::NotSubmitted);
                let error = inbox.routes.get_for_receive(&key).err().unwrap();
                assert_eq!(error.kind, ErrorKind::ResyncRequired);
                let mut unknown = key.clone();
                unknown.connection_id = "foreign-connection".parse().unwrap();
                let error = inbox.routes.get_for_receive(&unknown).err().unwrap();
                assert_eq!(error.kind, ErrorKind::Unsupported);
            }
            let result = once::<Fixed>(&mut pending, &stop, |_| {
                panic!("changed binding reached local enqueue")
            });
            let error = result.err().unwrap();
            if changed == 0 {
                // An encoded send pending across connection end is refused
                // like a fresh packet-send lookup on the ended connection.
                assert_eq!(error.kind, ErrorKind::ResyncRequired);
            } else {
                assert!(matches!(
                    error.kind,
                    ErrorKind::Unsupported | ErrorKind::Conflict
                ));
            }
            assert_eq!(error.certainty, Certainty::NotSubmitted);
        }
        // An actual newer hold/resume observation restores all effective
        // binding fields. Only its relevant gate stamp can reject this old
        // encoded original; do not let restored direction revive it.
        {
            let (key, cache, inbox) = fixture();
            let stop = CancellationToken::new();
            let (mut pending, _response) = pending(
                &key,
                &inbox.routes,
                tokio::time::Instant::now() + Duration::from_secs(1),
            );
            {
                let entries = cache.lock().unwrap();
                let entry = entries.get(&key.connection_id).unwrap();
                inbox
                    .install(
                        &key.conversation_id,
                        &key.session_id,
                        &key.connection_id,
                        &entry.selected,
                    )
                    .unwrap();
            }
            for (action, revision) in [("hold", 2u64), ("resume", 3u64)] {
                let operation = OperationKey {
                    operation_id: format!("pending-{action}").parse().unwrap(),
                    command: "connection.update".into(),
                    scope: OperationScope {
                        conversation_id: Some(key.conversation_id.clone()),
                        session_id: Some(key.session_id.clone()),
                        connection_id: Some(key.connection_id.clone()),
                    },
                };
                let intent = if action == "hold" {
                    serde_json::json!({"action":"hold","details":{"direction":"inactive"},"streams":["audio"]})
                } else {
                    serde_json::json!({"action":"resume","streams":["audio"]})
                };
                let result = serde_json::json!({"connection_id":"connection","connection_generation":1,"stream_revision":revision,"resources_changed":false,"action":action,"gate_streams":[{"binding":{"stream_id":"audio","medium":"audio","direction":"sendrecv","codec":{"name":"opus","params":{"payload_type":111,"sample_rate":48000,"channels":1}},"stream_local_id":7,"stream_generation":1,"connection_generation":1},"state":if action=="hold"{"paused"}else{"active"},"source_muted":false,"held_direction":null}]});
                let frame=crate::canonical::Envelope::from_value(serde_json::json!({"v":2,"type":"operation.updated","id":format!("fact-{action}"),"ts":chrono::Utc::now(),"cid":"room","sid":"session","connid":"connection","operation_id":operation.operation_id.as_str(),"in_reply_to":"original-control","payload":{"operation_id":operation.operation_id.as_str(),"state":"completed","revision":1,"result":result}})).unwrap();
                controls::observe(&cache, &inbox, &operation, &intent, revision - 1, &frame)
                    .unwrap();
            }
            let MediaSend::Packet(encoded) = &pending.command.packet else {
                unreachable!()
            };
            {
                let current = inbox.routes.get(&key).unwrap();
                let stamp = current.generation;
                assert!(
                    same_binding(&current.binding, &encoded.route.binding),
                    "hold/resume must restore exact effective direction/hop/codec"
                );
                let stamp = stamp.unwrap();
                assert_eq!(stamp.0, encoded.route.generation.unwrap().0);
                assert_ne!(
                    stamp.1,
                    encoded.route.generation.unwrap().1,
                    "newer actual gate stamp never reached fixture"
                );
            }
            let error = once::<Fixed>(&mut pending, &stop, |_| {
                panic!("hold/resume revived old pending media")
            })
            .err()
            .unwrap();
            assert_eq!(error.kind, ErrorKind::Conflict);
            assert_eq!(error.certainty, Certainty::NotSubmitted);
        }
        let (key, _cache, inbox) = fixture();
        let stop = CancellationToken::new();
        let (mut pending, _response) = pending(
            &key,
            &inbox.routes,
            tokio::time::Instant::now() + Duration::from_secs(1),
        );
        let calls = AtomicUsize::new(0);
        let result = once(&mut pending, &stop, |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Fixed(Some(Err(crate::ClientError::Transport))))
        });
        let error = result.err().unwrap();
        assert_eq!(error.kind, ErrorKind::TransportUncertain);
        assert_eq!(error.certainty, Certainty::NotSubmitted);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
