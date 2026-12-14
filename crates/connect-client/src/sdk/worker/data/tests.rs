mod wake;
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::json;

fn fixture(
    codec: Value,
) -> (
    streams::StreamKey,
    std::sync::Mutex<NativeCache>,
    Inbox,
    media::Inbox,
) {
    let key = streams::StreamKey {
        conversation_id: "room".parse().unwrap(),
        session_id: "session".parse().unwrap(),
        connection_id: "connection".parse().unwrap(),
        stream_id: "data".parse().unwrap(),
    };
    let revision = StreamRevision::try_from(1).unwrap();
    let entry = NativeConnection {
        session: key.session_id.clone(),
        conversation: key.conversation_id.clone(),
        selected: NativeNegotiation {
            video_feedback: Default::default(),
            source_clock: false,
            stream_revision: revision,
            streams: vec![NegotiatedStream {
                id: key.stream_id.clone(),
                medium: Medium::Data,
                direction: Direction::Recvonly,
                codec,
                stream_local_id: None,
            }],
        },
        ended: false,
        known_revision: revision,
        participant: "local".parse().unwrap(),
        wire_handles: BTreeMap::from([(key.stream_id.clone(), 9)]),
        local_capabilities: json!({}),
        server_capabilities: json!({}),
        reserved_handles: [9].into(),
        generations: BTreeMap::from([(key.stream_id.clone(), 1)]),
        prepared: None,
        gates: BTreeMap::new(),
        selectors: VecDeque::new(),
        reconciliation: None,
        routing_waiters: Default::default(),
    };
    let media = media::Inbox::default();
    media.routes.publish(&key.connection_id, &entry);
    let cache = std::sync::Mutex::new(NativeCache::from([(key.connection_id.clone(), entry)]));
    (key, cache, Inbox::default(), media)
}

#[tokio::test(start_paused = true)]
async fn session_terminal_signals_an_armed_data_reader_without_a_timer_poll() {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake, Waker};

    #[derive(Default)]
    struct WakeFlag(AtomicBool);
    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let (key, cache, inbox, media) =
        fixture(json!({"name":"json","params":{"reliability":"reliable_ordered"}}));
    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(flag.clone());
    let mut cx = Context::from_waker(&waker);
    let options = RequestOptions::new(Duration::from_secs(1)).unwrap();
    let receive = inbox.receive(&cache, &media.routes, &key, options);
    tokio::pin!(receive);
    let started = tokio::time::Instant::now();
    assert!(receive.as_mut().poll(&mut cx).is_pending());
    inbox
        .session_ended(&key.conversation_id, &"sibling".parse().unwrap())
        .unwrap();
    inbox
        .session_ended(&"elsewhere".parse().unwrap(), &key.session_id)
        .unwrap();
    assert!(!flag.0.load(Ordering::SeqCst));
    cache
        .lock()
        .unwrap()
        .get_mut(&key.connection_id)
        .unwrap()
        .ended = true;
    inbox
        .session_ended(&key.conversation_id, &key.session_id)
        .unwrap();
    assert!(flag.0.swap(false, Ordering::SeqCst));
    assert_eq!(receive.await.unwrap_err().kind, ErrorKind::Unsupported);
    assert_eq!(started, tokio::time::Instant::now());
}

#[tokio::test]
async fn temporary_direction_changes_cannot_clear_a_reliable_gap_but_a_new_generation_can() {
    let (key, cache, inbox, media) =
        fixture(json!({"name":"json","params":{"reliability":"reliable_ordered"}}));
    let frame = |i| {
        Envelope::from_value(json!({"v":2,"type":"message.send","id":format!("frame-{i}"),"ts":chrono::Utc::now(),"cid":"room","sid":"session","connid":"connection","operation_id":format!("original-{i}"),"payload":{"msg_id":format!("message-{i}"),"from":"remote","to":["local"],"label":"data","content_type":"application/json","body":"{}","body_encoding":"utf8","reliability":{"mode":"reliable_ordered"}}})).unwrap()
    };
    for i in 0..33 {
        assert!(inbox.frame(&cache, &media.routes, &frame(i)).unwrap());
    }
    let wait = || RequestOptions::new(Duration::from_secs(1)).unwrap();
    assert_eq!(
        inbox
            .receive(&cache, &media.routes, &key, wait())
            .await
            .unwrap_err()
            .kind,
        ErrorKind::ResyncRequired
    );
    cache
        .lock()
        .unwrap()
        .get_mut(&key.connection_id)
        .unwrap()
        .selected
        .streams[0]
        .direction = Direction::Inactive;
    media.routes.publish(
        &key.connection_id,
        &cache.lock().unwrap()[&key.connection_id],
    );
    assert_eq!(
        inbox
            .receive(&cache, &media.routes, &key, wait())
            .await
            .unwrap_err()
            .kind,
        ErrorKind::Unsupported
    );
    cache
        .lock()
        .unwrap()
        .get_mut(&key.connection_id)
        .unwrap()
        .selected
        .streams[0]
        .direction = Direction::Recvonly;
    media.routes.publish(
        &key.connection_id,
        &cache.lock().unwrap()[&key.connection_id],
    );
    assert_eq!(
        inbox
            .receive(&cache, &media.routes, &key, wait())
            .await
            .unwrap_err()
            .kind,
        ErrorKind::ResyncRequired
    );
    cache
        .lock()
        .unwrap()
        .get_mut(&key.connection_id)
        .unwrap()
        .generations
        .insert(key.stream_id.clone(), 2);
    media.routes.publish(
        &key.connection_id,
        &cache.lock().unwrap()[&key.connection_id],
    );
    assert!(inbox.frame(&cache, &media.routes, &frame(34)).unwrap());
    assert_eq!(
        inbox
            .receive(&cache, &media.routes, &key, wait())
            .await
            .unwrap()
            .message_id
            .as_str(),
        "message-34"
    );
}

#[tokio::test]
async fn reliable_body_decode_leaves_shared_media_cache_available_and_fences_the_generation() {
    let (key, cache, inbox, media) =
        fixture(json!({"name":"binary","params":{"reliability":"reliable_ordered"}}));
    let bytes = vec![0xa5; api::MAX_BYTES];
    let encoded = STANDARD.encode(&bytes);
    let frame = |operation: &str| {
        Envelope::from_value(json!({
            "v": 2, "type": "message.send", "id": operation, "ts": chrono::Utc::now(),
            "cid": "room", "sid": "session", "connid": "connection", "operation_id": operation,
            "payload": {
                "msg_id": operation, "from": "remote", "to": ["local"], "label": "data",
                "content_type": "application/octet-stream", "body": encoded,
                "body_encoding": "base64", "reliability": {"mode": "reliable_ordered"}
            }
        }))
        .unwrap()
    };

    let stale = frame("original");
    assert!(inbox
        .frame_with_body(&cache, &media.routes, &stale, |payload, codec| {
            let mut current = cache
                .try_lock()
                .expect("body decode must leave RTP cache free");
            current
                .get_mut(&key.connection_id)
                .unwrap()
                .generations
                .insert(key.stream_id.clone(), 2);
            drop(current);
            api::body(payload, codec)
        })
        .unwrap());
    {
        let state = inbox.state.lock().unwrap();
        assert_eq!(state.stats.unowned_frames, 1);
        assert_eq!(state.messages, 0);
    }
    media.routes.publish(
        &key.connection_id,
        &cache.lock().unwrap()[&key.connection_id],
    );
    assert!(inbox
        .frame(&cache, &media.routes, &frame("successor"))
        .unwrap());
    let result = inbox
        .receive(
            &cache,
            &media.routes,
            &key,
            RequestOptions::new(Duration::from_secs(1)).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(result.operation_id.as_str(), "successor");
    assert_eq!(result.payload, api::DataPayload::Binary(bytes));
}
