use super::*;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};

#[derive(Default)]
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

struct Reader {
    key: streams::StreamKey,
    cache: std::sync::Mutex<NativeCache>,
    inbox: Inbox,
    media: media::Inbox,
}

impl Reader {
    fn new() -> Self {
        let (key, cache, inbox, media) =
            fixture(json!({"name":"json","params":{"reliability":"reliable_ordered"}}));
        let reader = Self {
            key,
            cache,
            inbox,
            media,
        };
        reader.publish(|entry| {
            let mut sibling = entry.selected.streams[0].clone();
            sibling.id = "other".parse().unwrap();
            entry.generations.insert(sibling.id.clone(), 1);
            entry.selected.streams.push(sibling);
        });
        reader
    }

    fn publish(&self, change: impl FnOnce(&mut NativeConnection)) {
        let mut cache = self.cache.lock().unwrap();
        let entry = cache.get_mut(&self.key.connection_id).unwrap();
        change(entry);
        self.media.routes.publish(&self.key.connection_id, entry);
    }

    async fn read(&self) -> Result<ReceivedData> {
        let wait = RequestOptions::new(Duration::from_secs(2)).unwrap();
        self.inbox
            .receive(&self.cache, &self.media.routes, &self.key, wait)
            .await
    }

    fn enqueue(&self, label: &str, id: &str) {
        let frame = Envelope::from_value(json!({
            "v":2, "type":"message.send", "ts":chrono::Utc::now(), "id":id, "operation_id":id,
            "cid":"room","sid":"session","connid":"connection",
            "payload":{"msg_id":id,"from":"remote","to":["local"],"label":label,
                "content_type":"application/json","body":"{}","body_encoding":"utf8",
                "reliability":{"mode":"reliable_ordered"}}
        }))
        .unwrap();
        assert!(self
            .inbox
            .frame(&self.cache, &self.media.routes, &frame)
            .unwrap());
    }
}

#[tokio::test(start_paused = true)]
async fn an_unrelated_data_stream_cannot_wake_the_reader() {
    let reader = Reader::new();
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    let mut cx = Context::from_waker(&waker);
    let mut pending = Box::pin(reader.read());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    reader.publish(|entry| entry.selected.streams[1].direction = Direction::Sendrecv);
    reader.enqueue("other", "sibling");
    assert_eq!(
        reader.inbox.state.lock().unwrap().stats.accepted_messages,
        1
    );
    assert!(!flag.0.load(Ordering::Acquire));
    reader.enqueue("data", "original");
    assert!(flag.0.load(Ordering::Acquire));
    assert_eq!(pending.await.unwrap().operation_id.as_str(), "original");
    assert_eq!(reader.inbox.state.lock().unwrap().messages, 1);
}

#[tokio::test(start_paused = true)]
async fn generation_rollover_wakes_and_rearms_without_consuming_a_stale_frame() {
    let reader = Reader::new();
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    let mut cx = Context::from_waker(&waker);
    let mut pending = Box::pin(reader.read());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    reader.publish(|_| {});
    assert!(!flag.0.load(Ordering::Acquire));
    reader.publish(|entry| {
        entry.generations.insert(reader.key.stream_id.clone(), 2);
    });
    assert!(flag.0.swap(false, Ordering::AcqRel));
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    reader.enqueue("data", "retired");
    assert!(flag.0.swap(false, Ordering::AcqRel));
    reader.publish(|entry| {
        entry.generations.insert(reader.key.stream_id.clone(), 3);
    });
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        reader
            .inbox
            .state
            .lock()
            .unwrap()
            .stats
            .binding_change_drops,
        1
    );
    reader.enqueue("data", "current");
    assert!(flag.0.load(Ordering::Acquire));
    assert_eq!(pending.await.unwrap().message_id.as_str(), "current");
}

#[tokio::test(start_paused = true)]
async fn direction_withdrawal_is_terminal_for_the_pending_data_wait() {
    let reader = Reader::new();
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    let mut cx = Context::from_waker(&waker);
    let mut pending = Box::pin(reader.read());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    reader.publish(|entry| entry.selected.streams[0].direction = Direction::Inactive);
    assert!(flag.0.load(Ordering::Acquire));
    assert_eq!(pending.await.unwrap_err().kind, ErrorKind::Unsupported);
}

#[tokio::test(start_paused = true)]
async fn route_and_queue_edges_are_latched_before_the_first_wait_poll() {
    enum Edge {
        Packet,
        Retirement,
        Shutdown,
    }
    for edge in [Edge::Packet, Edge::Retirement, Edge::Shutdown] {
        let reader = Reader::new();
        let waiting = {
            let cache = reader.cache.lock().unwrap();
            let mut state = reader.inbox.state.lock().unwrap();
            let queue = state.queues.entry(reader.key.clone()).or_insert_with(|| {
                let b = binding(&cache, &reader.key, false).unwrap();
                let signal = Signal::capture(&reader.media.routes, &reader.key, &b).unwrap();
                Queue::new(b, signal)
            });
            queue.listen()
        };
        match edge {
            Edge::Packet => reader.enqueue("data", "original"),
            Edge::Retirement => reader.publish(|entry| entry.ended = true),
            Edge::Shutdown => reader.inbox.end(),
        }
        tokio::time::timeout(Duration::ZERO, waiting).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_an_awakened_clone_preserves_the_packet_for_its_waiting_sibling() {
    let reader = Reader::new();
    let mut first = Box::pin(reader.read());
    let mut second = Box::pin(reader.read());
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    assert!(first
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    assert!(second
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    reader.enqueue("data", "original");
    drop(first);
    assert!(flag.0.load(Ordering::Acquire));
    assert_eq!(second.await.unwrap().message_id.as_str(), "original");
    assert_eq!(reader.inbox.state.lock().unwrap().messages, 0);
}

fn withdraw_and_restore(reader: &Reader) {
    reader.publish(|entry| entry.selected.streams[0].direction = Direction::Inactive);
    reader.publish(|entry| entry.selected.streams[0].direction = Direction::Recvonly);
}

#[tokio::test(start_paused = true)]
async fn stalled_reader_cannot_cross_a_restored_receive_gate() {
    let reader = Reader::new();
    let mut pending = Box::pin(reader.read());
    assert!(pending
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    reader.enqueue("data", "before");
    withdraw_and_restore(&reader);
    reader.enqueue("data", "after");
    assert_eq!(pending.await.unwrap_err().kind, ErrorKind::Unsupported);
    assert_eq!(reader.read().await.unwrap().message_id.as_str(), "after");
    assert_eq!(
        reader
            .inbox
            .state
            .lock()
            .unwrap()
            .stats
            .binding_change_drops,
        1
    );
}

#[tokio::test(start_paused = true)]
async fn restored_receive_gate_discards_buffered_data_even_without_a_waiter() {
    let reader = Reader::new();
    reader.enqueue("data", "before");
    withdraw_and_restore(&reader);
    reader.enqueue("data", "after");
    assert_eq!(reader.read().await.unwrap().message_id.as_str(), "after");
    assert_eq!(
        reader
            .inbox
            .state
            .lock()
            .unwrap()
            .stats
            .binding_change_drops,
        1
    );
}

#[tokio::test(start_paused = true)]
async fn withdrawing_the_gate_during_decode_refuses_that_original_frame() {
    let reader = Reader::new();
    let frame = Envelope::from_value(json!({
        "v":2, "type":"message.send", "ts":chrono::Utc::now(), "id":"before", "operation_id":"original",
        "cid":"room","sid":"session","connid":"connection",
        "payload":{"msg_id":"original","from":"remote","to":["local"],"label":"data",
            "content_type":"application/json","body":"{}","body_encoding":"utf8",
            "reliability":{"mode":"reliable_ordered"}}
    })).unwrap();
    assert!(reader
        .inbox
        .frame_with_body(&reader.cache, &reader.media.routes, &frame, |p, c| {
            withdraw_and_restore(&reader);
            api::body(p, c)
        })
        .unwrap());
    assert_eq!(reader.inbox.state.lock().unwrap().stats.unowned_frames, 1);
    reader.enqueue("data", "after");
    assert_eq!(reader.read().await.unwrap().message_id.as_str(), "after");
}
