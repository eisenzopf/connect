//! UCTP retains optional fields outside declared opaque descriptor values.
use super::*;

pub(super) fn extend(frame: &mut Value) {
    let key = match frame["type"].as_str().unwrap() {
        "stream.opened" => "/payload/stream",
        "connection.ready" | "connection.quality" => "/payload/streams/0",
        "session.participant.joined" => "/payload/participant",
        "session.started" => "/payload/active_connections/0",
        "session.participant.left" | "session.ended" => "/payload",
        "recording.vcon-ready" => "/payload/vcon_handle",
        "capability.advertise" => "/payload/capabilities",
        _ => unreachable!(),
    };
    frame.pointer_mut(key).unwrap()["future_notice"] = json!({"extension":42});
}

#[tokio::test]
async fn signed_unsupported_descriptor_fields_are_preserved_by_the_worker_fallback() {
    let (mut peer, host, _) =
        controlled(Fault::SdkWorker(Traffic::Notices(Sequence::Extensions))).await;
    for (index, kind) in KINDS.into_iter().enumerate() {
        let receipt = peer.operation_get("original-send", scope()).await.unwrap();
        assert_eq!(receipt.revision, index as u64 + 1);
        let frame = peer.receive().await.unwrap();
        assert_eq!(frame.kind(), kind);
        assert!(frame.original()["signature"].is_object());
        let original = frame.original().clone();
        peer.retain_unmatched_frame(frame).unwrap();
        if kind == "capability.advertise" {
            // The entire capabilities value is intentionally opaque.
            assert!(peer.events.is_empty());
        } else {
            assert_eq!(peer.events.len(), 1, "{kind}");
            assert_eq!(peer.receive().await.unwrap().original(), &original);
        }
        assert_eq!(peer.event_bytes, 0);
    }
    peer.close();
    join(host).await;
}
