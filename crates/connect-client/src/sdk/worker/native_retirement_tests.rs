//! Public operation observations and the actual PLI datagram admission path.
use super::*;
use crate::canonical::Envelope;
use crate::sdk::video_feedback::epochs::tests::{notice_value, selected};
use serde_json::json;
use std::net::UdpSocket;

pub(super) fn install(
    cache: &mut NativeCache,
    inbox: &media::Inbox,
    id: &str,
    handle: u16,
) -> streams::StreamKey {
    let mut value = notice_value(u128::from(handle), 1, 100, 3000);
    value["connid"] = json!(id);
    value["payload"]["stream_local_id"] = json!(handle);
    let notice =
        crate::sdk::video_feedback::epochs::Notice::read(&Envelope::from_value(value).unwrap())
            .unwrap();
    let key = notice.key.clone();
    let mut negotiated = selected();
    negotiated.streams[0].stream_local_id = Some(handle);
    let entry = NativeConnection {
        session: key.session_id.clone(),
        conversation: key.conversation_id.clone(),
        known_revision: negotiated.stream_revision,
        selected: negotiated,
        ended: false,
        participant: "publisher".parse().unwrap(),
        wire_handles: [(key.stream_id.clone(), handle)].into(),
        local_capabilities: json!({}),
        server_capabilities: json!({}),
        reserved_handles: [handle].into(),
        generations: [(key.stream_id.clone(), 1)].into(),
        prepared: None,
        gates: Default::default(),
        selectors: Default::default(),
        reconciliation: None,
        routing_waiters: Default::default(),
    };
    inbox
        .install(
            &key.conversation_id,
            &key.session_id,
            &key.connection_id,
            &entry.selected,
        )
        .unwrap();
    inbox.install_epoch(notice).unwrap();
    inbox.routes.publish(&key.connection_id, &entry);
    cache.insert(key.connection_id.clone(), entry);
    key
}

fn observation(state: &str, record: &str, completion: &Value) -> ReplyBatch {
    let envelope = |kind: &str, payload: Value| {
        Envelope::from_value(json!({
        "v":2,"type":kind,"id":format!("reply-{}",kind.replace('.',"-")),"ts":"2026-11-03T00:00:00Z",
        "cid":"room","sid":"session","connid":"source","in_reply_to":"read","payload":payload
    })).unwrap()
    };
    let mut payload = json!({"operation_id":"original","command_type":"connection.replace",
        "record_id":record,"expected_revision":3,"revision":if state=="preparing"{1}else{2},"state":state});
    if state == "completed" {
        payload["result"] = completion.clone();
    }
    ReplyBatch {
        request_id: "read".into(),
        frames: vec![
            envelope("operation.updated", payload),
            envelope("ack", json!({})),
        ],
    }
}

#[tokio::test]
async fn completed_movement_fences_captured_pli_and_keeps_neighbor_on_wire() {
    let inbox = Arc::new(media::Inbox::default());
    let mut cache = NativeCache::new();
    let old = install(&mut cache, &inbox, "source", 7);
    let kept = install(&mut cache, &inbox, "remote", 8);
    let passive = install(&mut cache, &inbox, "passive", 9);
    let (requests, mut request_rx) = mpsc::channel(1);
    let (media_requests, mut media_rx) = mpsc::channel(1);
    let client = Client {
        shared: Arc::new(Shared {
            authority_expires: chrono::Utc::now() + chrono::Duration::hours(1),
            invitations: Default::default(),
            operations: Default::default(),
            offers: Default::default(),
            requests,
            stop: CancellationToken::new(),
            closed: Default::default(),
            slots: Arc::new(Semaphore::new(2)),
            abandoned: Default::default(),
            native: Arc::new(std::sync::Mutex::new(cache)),
            media: inbox.clone(),
            data: Default::default(),
            records: crate::canonical::records::RecordDownload::for_test(),
            media_requests,
            task: Mutex::new(None),
        }),
        tenant_id: "tenant".parse().unwrap(),
        native_video_feedback: true,
        application: None,
    };
    let operation = Operation::new(
        client.clone(),
        OperationReference {
            kind: client.operation_kinds().connection_replace,
            key: OperationKey {
                operation_id: "original".parse().unwrap(),
                command: "connection.replace".into(),
                scope: OperationScope {
                    conversation_id: Some(old.conversation_id.clone()),
                    session_id: Some(old.session_id.clone()),
                    connection_id: Some(old.connection_id.clone()),
                },
            },
            continuation: Some(consultations::Continuation::Replacement {
                retained_connection_id: kept.connection_id.clone(),
                target: MoveTarget::Endpoint("endpoint_new".parse().unwrap()),
            }),
        },
    );
    let result: Value = serde_json::from_str(include_str!(
        "../../../../../sdk/tests/fixtures/native_move_activation.json"
    ))
    .unwrap();
    let observe = |state: &str, record: &str| {
        let reply = observation(state, record, &result);
        let options = RequestOptions::new(Duration::from_secs(1)).unwrap();
        (operation.status(options), reply)
    };
    let wire = UdpSocket::bind("127.0.0.1:0").unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let to = peer.local_addr().unwrap();
    peer.set_read_timeout(Some(Duration::from_millis(150)))
        .unwrap();
    let send = |route: &media_routes::Route, target: &media::feedback::KeyframeTarget| {
        route.deliver(|| {
            inbox.send_keyframe(&route.binding, target, |bytes| {
                assert_eq!(wire.send_to(bytes, to).unwrap(), bytes.len());
                Ok(())
            })
        })
    };
    let read = || {
        let mut packet = [0; 128];
        peer.recv(&mut packet).map(|n| {
            rvoip_uctp::substrate::observe_video_feedback_datagram(&packet[..n])
                .unwrap()
                .stream_local_id
        })
    };
    let old_route = inbox.routes.get(&old).unwrap();
    let old_pending = inbox.keyframe_target(&old).unwrap();
    let neighbor = inbox.routes.get(&kept).unwrap();
    let neighbor_pending = inbox.keyframe_target(&kept).unwrap();
    for (state, record, valid, incumbent_owns_media) in [
        ("preparing", "record_original", true, true),
        ("completed", "foreign", false, true),
        ("completed", "record_original", true, false),
        ("preparing", "record_original", true, false),
    ] {
        let (status, reply) = observe(state, record);
        let (out, ()) = tokio::join!(status, async {
            let command = request_rx.recv().await.unwrap();
            assert_eq!(command.kind, "operation.get");
            assert!(command.reply.send(Ok(reply)).is_ok());
        });
        assert_eq!(out.is_ok(), valid);
        if incumbent_owns_media {
            send(&old_route, &old_pending).unwrap();
            assert_eq!(read().unwrap(), 7);
        }
    }
    // The pending command captured the old PLI before the cut. Use the same
    // production route/inbox/transport call order after the signed result.
    let stale = send(&old_route, &old_pending);
    let observed = read();
    assert!(
        observed.is_err(),
        "retired feedback reached real UDP side: {observed:?}, local result: {stale:?}"
    );
    assert_eq!(stale.unwrap_err().certainty, Certainty::NotSubmitted);
    assert!(inbox.routes.get(&old).is_err());
    assert!(Arc::ptr_eq(&neighbor, &inbox.routes.get(&kept).unwrap()));

    let public_stream = |key: &streams::StreamKey| {
        client
            .conversation_by_id(key.conversation_id.clone())
            .session_by_id(key.session_id.clone())
            .connection_by_id(key.connection_id.clone())
            .stream_by_id(key.stream_id.clone())
    };
    let options = || RequestOptions::new(Duration::from_secs(1)).unwrap();
    let refusal = public_stream(&old)
        .request_keyframe(options())
        .await
        .unwrap_err();
    assert_eq!(refusal.kind, ErrorKind::ResyncRequired);
    assert_eq!(refusal.certainty, Certainty::NotSubmitted);
    assert!(matches!(
        media_rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        read().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    ));

    let neighbor_stream = public_stream(&kept);
    let (submitted, ()) = tokio::join!(neighbor_stream.request_keyframe(options()), async {
        let command = tokio::time::timeout(Duration::from_secs(1), media_rx.recv())
            .await
            .expect("current neighbor submits to the same queue")
            .unwrap();
        let MediaSend::Keyframe { route, target } = &command.packet else {
            panic!("expected neighbor feedback");
        };
        assert!(Arc::ptr_eq(route, &neighbor));
        assert!(command.reply.send(send(route, target)).is_ok());
    });
    submitted.unwrap();
    assert_eq!(read().unwrap(), 8);

    // A peer that did not originate the movement only sees conversation.get.
    // A cross-session observation is rejected before the valid sibling is cut.
    let passive_route = inbox.routes.get(&passive).unwrap();
    let passive_pending = inbox.keyframe_target(&passive).unwrap();
    let connection = client
        .conversation_by_id(passive.conversation_id.clone())
        .session_by_id(passive.session_id.clone())
        .connection_by_id(passive.connection_id.clone());
    for (foreign, state, expected) in [
        (true, "retired", false),
        (false, "retired", true),
        (false, "ready", true),
    ] {
        let item = |id: &str, sid: &str, state: &str| {
            json!({"kind":"connection","data":{
            "connection_id":id,"session_id":sid,"participant_id":"publisher","membership_epoch":1,"device_id":"device",
            "endpoint_id":"endpoint","generation":1,"revision":2,"state":state}})
        };
        let mut items = vec![
            json!({"kind":"conversation","data":{"conversation_id":"room","revision":2,"closed":false,"policy":"persistent"}}),
            item("passive", "session", state),
        ];
        if foreign {
            items.push(item("remote", "another-session", "retired"));
        }
        let frames= [
            ("conversation.snapshot",json!({"revision":2,"cursor":"cursor","items":items,"has_more":false})),
            ("ack",json!({})),
        ].into_iter().map(|(kind,payload)|Envelope::from_value(json!({
            "v":2,"type":kind,"id":format!("snapshot-{}",kind.replace('.',"-")),"ts":"2026-11-03T00:00:00Z",
            "cid":"room","in_reply_to":"read","payload":payload})).unwrap()).collect();
        let (result, ()) = tokio::join!(
            connection.refresh(RequestOptions::new(Duration::from_secs(1)).unwrap()),
            async {
                let q = request_rx.recv().await.unwrap();
                assert_eq!(q.kind, "conversation.get");
                assert!(q
                    .reply
                    .send(Ok(ReplyBatch {
                        request_id: "read".into(),
                        frames
                    }))
                    .is_ok());
            }
        );
        assert_eq!(result.is_ok(), expected);
        if foreign {
            send(&passive_route, &passive_pending).unwrap();
            assert_eq!(read().unwrap(), 9);
        } else {
            assert!(send(&passive_route, &passive_pending).is_err());
            assert!(read().is_err());
        }
        send(&neighbor, &neighbor_pending).unwrap();
        assert_eq!(read().unwrap(), 8);
    }
}
