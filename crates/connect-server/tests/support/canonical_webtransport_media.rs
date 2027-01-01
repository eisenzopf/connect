//! Independent canonical WT media against actual Store/adapter/Core bindings.
use super::*;
use connect_client::{
    canonical::CanonicalHttpClient,
    session_control::{Action, Request},
};
use connect_protocol::transitions::{OperationAction, OperationState};
#[path = "canonical_pcmu_marker.rs"]
mod pcmu_marker;
pub(super) use pcmu_marker::{tone_decoded, tone_packet};

#[path = "canonical_webtransport_media/identities.rs"]
mod identities;
pub(super) use identities::*;
#[path = "canonical_webtransport_media/browser_moves.rs"]
mod browser_moves;
#[path = "media_operation_completion.rs"]
pub(super) mod operation_completion;
#[path = "canonical_webtransport_media/quiet_streams.rs"]
mod quiet_streams;
#[path = "canonical_webtransport_media/ring.rs"]
mod ring;
fn scopes(frame: &mut Value, cid: &str, operation: &str, connection: &str) {
    frame["cid"] = json!(cid);
    frame["sid"] = json!("http3-media-session");
    frame["connid"] = json!(connection);
    frame["operation_id"] = json!(operation);
}
fn caps() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
impl Http3Peer {
    pub(super) async fn completed(&mut self, cid: &str, operation: &str) {
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let mut request = envelope("operation.get", json!({"operation_id": operation}));
            request["cid"] = json!(cid);
            let id = self.send(request, true).await;
            let mut state = None;
            let mut done = false;
            for _ in 0..128 {
                let frame = self.read().await;
                if frame.original()["in_reply_to"] != id {
                    continue;
                }
                assert_ne!(frame.kind(), "error", "{:?}", frame.original());
                if frame.kind() == "operation.updated" {
                    assert_eq!(frame.original()["payload"]["operation_id"], operation);
                    state = frame.original()["payload"]["state"]
                        .as_str()
                        .map(str::to_owned);
                }
                if frame.kind() == "ack" {
                    done = true;
                    break;
                }
            }
            assert!(done, "bounded current operation reply must end in ACK");
            if state.as_deref() == Some("completed") {
                return;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "native operation did not complete: {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    pub(super) async fn subscribe(
        &mut self,
        cid: &str,
        index: usize,
        source: &str,
        mut handle: u16,
    ) -> u16 {
        let operation = format!("http3-subscribe-{index}");
        let connection = format!("http3-media-connection-{index}");
        let mut request = envelope(
            "stream.subscribe",
            json!({"subscriptions":[{"from_participant":source,"kinds":["audio"]}]}),
        );
        scopes(&mut request, cid, &operation, &connection);
        request["expected_revision"] = json!(1);
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        let id = tokio::time::timeout_at(until, self.send(request, true))
            .await
            .expect("signed HTTP3 subscription submission exceeded its original cutoff");
        let mut reply = id.clone();
        let mut completion = operation_completion::Completion::new(&operation);
        let mut reply_observed = false;
        for _ in 0..128 {
            let frame = tokio::time::timeout_at(until, self.read())
                .await
                .expect("signed HTTP3 subscription exceeded its original cutoff");
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            if frame.kind() == "connection.offer" {
                assert_eq!(frame.original()["cid"], cid);
                assert_eq!(frame.original()["sid"], "http3-media-session");
                assert_eq!(frame.original()["connid"], connection);
                assert_eq!(frame.original()["operation_id"], operation);
                let p = &frame.original()["payload"];
                assert_eq!(p["substrate"], "webtransport");
                assert_eq!(p["substrate_setup"]["offer_id"], id);
                let setup = p["substrate_setup"]["streams"].as_array().unwrap();
                handle = setup.iter().find(|s| s["kind"] == "audio").unwrap()["stream_local_id"]
                    .as_u64()
                    .unwrap() as u16;
                let streams = setup.iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
                let mut response = envelope(
                    "connection.answer",
                    json!({"by_participant":p["by_participant"],"substrate":"webtransport","capabilities":caps(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]}),
                );
                scopes(&mut response, cid, &operation, &connection);
                response["in_reply_to"] = json!(frame.id());
                tokio::time::timeout_at(until, self.send(response, true))
                    .await
                    .expect("signed HTTP3 subscription answer exceeded its original cutoff");
            } else if frame.original()["in_reply_to"] == reply {
                match frame.kind() {
                    "operation.updated" => {
                        completion.observe(&frame, &reply);
                        if reply == id && completion.completed().is_none() {
                            eprintln!(
                                "HTTP3 subscription {index} observed original progress state={}",
                                frame.original()["payload"]["state"]
                            );
                        }
                        reply_observed = true;
                    }
                    "ack" => {
                        assert!(
                            reply_observed,
                            "signed HTTP3 ACK omitted its operation observation"
                        );
                        if completion.completed().is_some() {
                            return handle;
                        }
                        // Keep processing signed offers while waiting on the
                        // original operation's durable completion.
                        let wake =
                            (tokio::time::Instant::now() + Duration::from_millis(10)).min(until);
                        tokio::time::sleep_until(wake).await;
                        assert!(
                            tokio::time::Instant::now() < until,
                            "signed HTTP3 subscription did not complete within its original cutoff"
                        );
                        let mut query =
                            envelope("operation.get", json!({"operation_id": operation}));
                        scopes(&mut query, cid, &operation, &connection);
                        reply = tokio::time::timeout_at(until, self.send(query, true))
                            .await
                            .expect("signed HTTP3 subscription status read exceeded its original cutoff");
                        reply_observed = false;
                    }
                    _ => {}
                }
            }
        }
        panic!("bounded signed subscription reply did not complete");
    }
    pub(super) async fn offer(&mut self, cid: &str, index: usize) -> u16 {
        let operation = format!("http3-media-offer-{index}");
        let connection = format!("http3-media-connection-{index}");
        let mut offer = envelope(
            "connection.offer",
            json!({"substrate":"webtransport","capabilities":caps(),"streams_offered":[{"id":format!("http3-voice-{index}"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}),
        );
        scopes(&mut offer, cid, &operation, &connection);
        offer["expected_revision"] = json!(0);
        let request = self.send(offer, true).await;
        eprintln!("HTTP3 media fixture stage: sent offer {index}");
        let mut local = None;
        for _ in 0..128 {
            let frame = self.read().await;
            eprintln!(
                "HTTP3 media fixture stage: offer {index} received {}",
                frame.kind()
            );
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            match frame.kind() {
                "connection.answer" if frame.original()["in_reply_to"] == request => {
                    assert_eq!(frame.original()["payload"]["substrate"], "webtransport");
                    local = Some(
                        frame.original()["payload"]["substrate_setup"]["streams"][0]
                            ["stream_local_id"]
                            .as_u64()
                            .unwrap() as u16,
                    );
                }
                "connection.offer" => {
                    assert_eq!(frame.original()["cid"], cid);
                    assert_eq!(frame.original()["sid"], "http3-media-session");
                    assert_eq!(frame.original()["connid"], connection);
                    assert_eq!(frame.original()["operation_id"], operation);
                    let p = &frame.original()["payload"];
                    assert_eq!(p["substrate"], "webtransport");
                    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
                    let mut answer = envelope(
                        "connection.answer",
                        json!({"by_participant":p["by_participant"],"substrate":"webtransport","capabilities":caps(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]}),
                    );
                    scopes(&mut answer, cid, &operation, &connection);
                    answer["in_reply_to"] = json!(frame.id());
                    self.send(answer, true).await;
                    // connection.answer terminates the original wire offer;
                    // native completion is proven by its current operation,
                    // not by inventing an additional root ACK.
                    self.completed(cid, &operation).await;
                    return local.expect("missing negotiated native handle");
                }
                _ => {}
            }
        }
        panic!("bounded independent HTTP3 media exchange exceeded its reply count")
    }
}
async fn decoded(
    from: &Http3Peer,
    to: &Http3Peer,
    source: u16,
    target: u16,
    start: u32,
    period: usize,
) {
    let send = async {
        for seq in start..start + 80 {
            from._session
                .send_datagram(tone_packet(source, seq, period).into())
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receive = tokio::time::timeout(Duration::from_secs(4), async {
        for _ in 0..256 {
            let bytes = to._session.read_datagram().await.unwrap();
            if tone_decoded(&bytes, target, period) {
                return;
            }
        }
        panic!("no independently decoded bipolar audio in bounded received frames");
    });
    let (_, result) = tokio::join!(send, receive);
    result.expect("actual authorized decoded WT duplex must reach the other Participant");
}
/// The original command as its owner reads it from the server.
async fn original_offer(
    f: &Fixture,
    credential: &str,
    operation: &str,
) -> connect_protocol::transitions::OperationRecord {
    let owner = f.server.store.authenticate(credential).unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let action = OperationAction::Get {
            operation_id: operation.into(),
        };
        let service = &f.server.service;
        match service
            .replace_operation_for_test(&owner.credential_id, action)
            .await
        {
            // A change of the Session is being published. Asking again is what
            // the answer asks for; every other refusal is final.
            Err(busy) if busy.code == "authority-busy" && tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            read => return read.unwrap().expect("the original offer is known"),
        }
    }
}
/// Durable state once both people are gone. The Session says who is connected;
/// the last write of a departure may follow a moment later, so the state has to
/// stay the same for a while.
async fn departed(f: &Fixture, cid: &str) -> connect_store::Snapshot {
    use connect_protocol::events::SnapshotItem;
    let owner = f.server.store.authenticate(&f.client.credential).unwrap();
    let durable = || connect_store::Store::inspect_snapshot(&f.config.database).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let page =
                f.server
                    .store
                    .conversation_snapshot(&owner.credential_id, cid, Default::default());
            let gone = page.is_ok_and(|page| {
                assert!(!page.has_more);
                !page
                    .items
                    .iter()
                    .any(|item| matches!(item, SnapshotItem::Connection(c) if c.state == "ready"))
            });
            let before = durable();
            tokio::time::sleep(Duration::from_millis(300)).await;
            if gone && durable() == before {
                return before;
            }
        }
    })
    .await
    .expect("both original connections must be gone before the status reads")
}
async fn duplex(algorithm: &str) {
    Box::pin(duplex_mode(algorithm, None)).await;
}
async fn duplex_mode(algorithm: &str, server_end: Option<bool>) {
    static LOGS: std::sync::Once = std::sync::Once::new();
    LOGS.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "connect_service=debug,rvoip_uctp=debug".into()),
            )
            .with_test_writer()
            .try_init();
    });
    eprintln!("HTTP3 media fixture stage: start {algorithm}");
    let f = fixture(algorithm).await;
    endpoint(&f, &f.client, 0);
    let peer = other(&f);
    eprintln!("HTTP3 media fixture stage: endpoints and enrollment ready");
    let (cid, initiator, recipient) = accepted(&f, &peer).await;
    eprintln!("HTTP3 media fixture stage: Session accepted");
    let mut first = Box::pin(Http3Peer::open(&f)).await;
    eprintln!("HTTP3 media fixture stage: first peer authenticated");
    let mut second = Box::pin(Http3Peer::open_config(&f, &peer)).await;
    eprintln!("HTTP3 media fixture stage: second peer authenticated");
    let a = first.offer(&cid, 0).await;
    let b = second.offer(&cid, 1).await;
    let a = first.subscribe(&cid, 0, &recipient, a).await;
    let b = second.subscribe(&cid, 1, &initiator, b).await;
    // Leave the original signed request one byte short on the same HTTP/3
    // session. Its reliable reader must wait while both datagram pumps work.
    let mut status = envelope(
        "operation.get",
        json!({"operation_id":"http3-media-offer-0"}),
    );
    status["cid"] = json!(cid);
    let (request, bytes) = first.control_frame(status, true);
    let (tail, prefix) = bytes.split_last().unwrap();
    first.writer.write_all(prefix).await.unwrap();
    tokio::join!(
        decoded(&first, &second, a, b, 1, 16),
        decoded(&second, &first, b, a, 1001, 32),
    );
    first
        .writer
        .write_all(std::slice::from_ref(tail))
        .await
        .unwrap();
    let mut saw_original = false;
    let mut acknowledged = false;
    for _ in 0..128 {
        let frame = first.read().await;
        if frame.original()["in_reply_to"] != request {
            continue;
        }
        assert_ne!(frame.kind(), "error", "{:?}", frame.original());
        if frame.kind() == "operation.updated" {
            assert_eq!(
                frame.original()["payload"]["operation_id"],
                "http3-media-offer-0"
            );
            assert_eq!(frame.original()["payload"]["state"], "completed");
            saw_original = true;
        }
        if frame.kind() == "ack" {
            acknowledged = true;
            break;
        }
    }
    assert!(
        saw_original && acknowledged,
        "the held signed status request did not resume"
    );
    let (started, _) = f
        .server
        .store
        .session_started_template(&cid, "http3-media-session")
        .unwrap();
    // Each person's own device, through the browser transport and no other.
    let mut active = started.active_connections.clone();
    active.sort_by(|a, b| a.connid.cmp(&b.connid));
    let active: Vec<_> = active
        .iter()
        .map(|c| (&*c.connid, &*c.participant_id, &*c.transport))
        .collect();
    assert_eq!(
        active,
        [
            ("http3-media-connection-0", &*initiator, "webtransport"),
            ("http3-media-connection-1", &*recipient, "webtransport"),
        ]
    );
    let mut originals = Vec::new();
    for (index, credential) in [&f.client.credential, &peer.credential].iter().enumerate() {
        let operation = format!("http3-media-offer-{index}");
        let record = original_offer(&f, credential, &operation).await;
        assert_eq!(record.command_type, "connection.offer");
        assert_eq!(record.state, OperationState::Completed);
        let connection = format!("http3-media-connection-{index}");
        assert_eq!(record.connection_id.as_deref(), Some(&*connection));
        originals.push(record);
    }
    if let Some(graceful) = server_end {
        let service = f.server.service.clone();
        if graceful {
            f.server.shutdown().await.unwrap();
        } else {
            drop(f.server);
        }
        tokio::time::timeout(Duration::from_secs(5), first.connection.closed())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), second.connection.closed())
            .await
            .unwrap();
        drop(first);
        drop(second);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let s = service.canonical_runtime_snapshot().unwrap();
                if s.physical_peers == 0 && s.connections == 0 && s.media_readers == 0 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("owned server end must retire live decoded WebTransport routes");
        return;
    }
    first.close().await;
    second.close().await;
    drop(first);
    drop(second);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let s = f.server.service.canonical_runtime_snapshot().unwrap();
            if s.physical_peers == 0 && s.connections == 0 && s.media_readers == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    // New physical readers recover original durable media status; reading a
    // completed offer must not allocate a replacement route or relabel it.
    // Wait until nobody in the conversation is shown with a connection and the
    // writes of the two departures are over, before comparing durable state
    // across read-only status recovery.
    let before = departed(&f, &cid).await;
    let expected_record = &originals[0].record_id;
    let mut fresh = Http3Peer::open(&f).await;
    let mut request = envelope(
        "operation.get",
        json!({"operation_id":"http3-media-offer-0"}),
    );
    request["cid"] = json!(cid);
    let id = fresh.send(request, true).await;
    let mut observed = false;
    let mut done = false;
    for _ in 0..128 {
        let frame = fresh.read().await;
        if frame.original()["in_reply_to"] != id {
            continue;
        }
        assert_ne!(frame.kind(), "error", "{:?}", frame.original());
        if frame.kind() == "operation.updated" {
            assert_eq!(
                frame.original()["payload"]["record_id"],
                expected_record.as_str()
            );
            assert_eq!(frame.original()["payload"]["state"], "completed");
            observed = true;
        }
        if frame.kind() == "ack" {
            done = true;
            break;
        }
    }
    assert!(done && observed);
    let mut native = CanonicalClient::open(f.client.clone()).await.unwrap();
    let retained = native
        .operation_get(
            "http3-media-offer-0",
            connect_client::canonical::CommandScope {
                conversation_id: Some(cid.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let retained = serde_json::to_value(retained).unwrap();
    assert_eq!(retained["record_id"], expected_record.as_str());
    assert_eq!(retained["state"], "completed");
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .connections,
        0
    );
    assert_eq!(
        connect_store::Store::inspect_snapshot(&f.config.database).unwrap(),
        before
    );
    native.shutdown().await.unwrap();
    fresh.close().await;
    drop(fresh);
    super::canonical_webtransport_lifecycle::drained(&f).await;
    f.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_http3_actual_decoded_duplex_uses_webtransport_bindings_eddsa() {
    duplex("EdDSA").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_http3_actual_decoded_duplex_uses_webtransport_bindings_es256() {
    duplex("ES256").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_shutdown_with_live_decoded_webtransport_media_retires_all_physical_bindings() {
    duplex_mode("EdDSA", Some(true)).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_drop_with_live_decoded_webtransport_media_retires_all_physical_bindings() {
    duplex_mode("ES256", Some(false)).await;
}
