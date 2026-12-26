//! Interleave one unsolicited signed notice with each *separate* request.
//! The physical reader cannot coalesce across the intervening completed ACK.
use super::*;
mod catch_up;
mod extensions;

const COUNT: usize = MAX_BATCH_FRAMES + 2;
const KINDS: [&str; 9] = [
    "capability.advertise",
    "stream.opened",
    "connection.ready",
    "connection.quality",
    "session.participant.joined",
    "session.started",
    "session.participant.left",
    "session.ended",
    "recording.vcon-ready",
];

#[derive(Clone, Copy)]
pub(in crate::canonical) enum Sequence {
    Sustained,
    CatchUp,
    Extensions,
    Receipts,
    /// A private consultation returns, told about the operation under query.
    Returning,
    /// Another person answers an invitation this client sent.
    Answered,
    Direct,
    Correlated,
    Revoke,
}

fn returning() -> Value {
    let mut value = envelope(
        "operation.updated",
        json!({
            "operation_id":"original-send","record_id":"consultation-record","state":"completed",
            "revision":7,"consultation":{
                "state":"returning","connection_id":"agent-browser","remote_continuing":true
            }
        }),
    );
    value["cid"] = json!("conv_one");
    value["sid"] = json!("session_one");
    value["operation_id"] = json!("original-send");
    value
}

fn answered(index: usize) -> Value {
    let kind = ["session.accept", "session.reject"][index % 2];
    sdk_invitations::answer(kind, &format!("invite-request-{index}"))
}

fn notice(index: usize) -> Value {
    let kind = KINDS[index % KINDS.len()];
    let binding = json!({"strm_id":"microphone","kind":"audio","codec":{"name":"opus","clock_rate":48000},"direction":"sendrecv","stream_local_id":1});
    let payload = match kind {
        "capability.advertise" => {
            json!({"by_participant":"part_source","capabilities":{"audio":{"version":index}},"trigger":"endpoint-change"})
        }
        "stream.opened" => {
            let mut stream = binding;
            stream["opened_at"] = json!(chrono::Utc::now());
            json!({"stream":stream})
        }
        "connection.ready" => json!({"streams":[binding]}),
        "connection.quality" => {
            json!({"interval_ms":1000,"streams":[{"strm_id":"microphone","bitrate_bps":32000,"packets_sent":45,"packets_received":48}]})
        }
        "session.participant.joined" => {
            json!({"participant":{"participant_id":"part_source","identity_id":"identity_source","kind":"human","role":"member","joined_at":chrono::Utc::now()},"via_connection":"source_one"})
        }
        "session.started" => {
            json!({"started_at":chrono::Utc::now(),"participants_present":["part_source"],"active_connections":[{"connid":"source_one","participant_id":"part_source","transport":"quic"}],"negotiated_capabilities":{}})
        }
        "session.participant.left" => {
            json!({"participant_id":"part_source","left_at":chrono::Utc::now(),"reason":"left"})
        }
        "session.ended" => {
            json!({"ended_at":chrono::Utc::now(),"by":"part_source","reason_code":200,"reason":"complete"})
        }
        "recording.vcon-ready" => {
            json!({"vcon_handle":{"uuid":"bbfcea44-501f-87b8-9092-345d2cdcba22","revision":1},"encrypted":false,"signed_by":[]})
        }
        _ => unreachable!(),
    };
    let mut value = envelope(kind, payload);
    value["cid"] = json!("conv_one");
    value["sid"] = json!("session_one");
    if !kind.starts_with("session.") && kind != "recording.vcon-ready" {
        value["connid"] = json!("source_one");
    }
    value
}

async fn signed(writer: &mut quinn::SendStream, signer: &Sig9421Signer, frame: Value) {
    let frame = signer.sign(&frame).unwrap();
    let raw = serde_json::to_vec(&frame).unwrap();
    Envelope::parse(&raw).unwrap();
    writer
        .write_all(&(raw.len() as u32).to_be_bytes())
        .await
        .unwrap();
    writer.write_all(&raw).await.unwrap();
}

pub(super) async fn emit(
    sequence: Sequence,
    mut request: Envelope,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
) {
    if matches!(sequence, Sequence::CatchUp) {
        return catch_up::emit(request, writer, signer).await;
    }
    let count = match sequence {
        Sequence::Sustained | Sequence::Returning | Sequence::Answered => COUNT,
        Sequence::Receipts => MAX_BATCH_FRAMES + 1,
        Sequence::Direct | Sequence::Extensions => KINDS.len(),
        _ => 1,
    };
    for i in 0..count {
        assert_eq!(request.kind(), "operation.get");
        assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
        assert_eq!(
            request.original()["payload"]["operation_id"],
            "original-send"
        );
        let mut frame = if matches!(sequence, Sequence::Receipts) {
            let operation = format!("prior-operation-{i}");
            let mut value = envelope(
                "operation.updated",
                json!({
                    "operation_id":operation,"record_id":format!("prior-record-{i}"),
                    "command_type":"message.send","state":"unknown","revision":1
                }),
            );
            value["cid"] = json!("conv_one");
            value["operation_id"] = json!(operation);
            value
        } else if matches!(sequence, Sequence::Returning) {
            returning()
        } else if matches!(sequence, Sequence::Answered) {
            answered(i)
        } else {
            notice(i)
        };
        if matches!(sequence, Sequence::Extensions) {
            extensions::extend(&mut frame);
        }
        if matches!(sequence, Sequence::Correlated) {
            frame["in_reply_to"] = json!(request.id());
        }
        signed(writer, signer, frame).await;
        if matches!(sequence, Sequence::Receipts) && i + 1 == count {
            // Stop after the first required receipt beyond the bound. Missing
            // overflow would time out, which must not satisfy the client.
            return;
        }
        if matches!(sequence, Sequence::Revoke) {
            signed(
                writer,
                signer,
                envelope("auth.bye", json!({"reason":"revoked"})),
            )
            .await;
            return;
        }
        if matches!(sequence, Sequence::Correlated) {
            return;
        }
        write(
            writer,
            signer,
            &request,
            "operation.updated",
            json!({"operation_id":"original-send","state":"unknown","revision":i+1}),
        )
        .await;
        write(writer, signer, &request, "ack", json!({})).await;
        if i + 1 < count {
            let mut header = [0u8; 4];
            if reader.read_exact(&mut header).await.is_err() {
                return;
            }
            let size = u32::from_be_bytes(header) as usize;
            assert!(size > 0 && size <= MAX_ENVELOPE_BYTES);
            let mut bytes = vec![0; size];
            reader.read_exact(&mut bytes).await.unwrap();
            request = Envelope::parse(&bytes).unwrap();
        }
    }
}

async fn join(host: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(3), host)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn signed_notices_cannot_exhaust_the_owned_sdk_across_separate_requests() {
    unread(Sequence::Sustained).await;
}

/// The same worker serves the Rust, Node and Python SDKs. The state in this
/// notice belongs to no waiter, and an installation can send any number of them.
#[tokio::test]
async fn a_returning_consultation_neither_ends_the_owned_sdk_nor_settles_its_operation() {
    unread(Sequence::Returning).await;
}

/// An application may invite any number of people. It learns their answers from
/// the Session and its events, so nobody reads these notices here.
#[tokio::test]
async fn answered_invitations_never_end_the_owned_sdk() {
    unread(Sequence::Answered).await;
}

#[tokio::test]
async fn direct_canonical_receive_gets_every_answer_to_an_invitation() {
    let (mut peer, host, _) =
        controlled(Fault::SdkWorker(Traffic::Notices(Sequence::Answered))).await;
    for index in 0..COUNT {
        peer.operation_get("original-send", scope()).await.unwrap();
        let frame = peer.receive().await.unwrap();
        let expected = answered(index);
        for field in [
            "type",
            "cid",
            "sid",
            "operation_id",
            "in_reply_to",
            "payload",
        ] {
            assert_eq!(frame.original()[field], expected[field], "{field}");
        }
    }
    // What this build does not know may matter to a newer reader.
    for (index, field) in [(0, "/payload"), (1, "/payload"), (0, "")] {
        let mut later = answered(index);
        later.pointer_mut(field).unwrap()["future_notice"] = json!(true);
        peer.retain_unmatched_frame(Envelope::from_value(later).unwrap())
            .unwrap();
        assert_eq!(peer.events.len(), 1, "{index} {field}");
        peer.receive().await.unwrap();
    }
    peer.close();
    join(host).await;
}

async fn unread(sequence: Sequence) {
    let (peer, host, _) = controlled(Fault::SdkWorker(Traffic::Notices(sequence))).await;
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let original = client
        .restore(reference(), client.operation_kinds().message_send)
        .unwrap();
    for request in 1..=COUNT {
        let observed = original
            .status(options())
            .await
            .unwrap_or_else(|e| panic!("request {request}: {:?}", e.kind));
        assert_eq!(observed.revision, request as u64);
        assert_eq!(observed.state, sdk::OperationState::Unknown);
    }
    client.close(options()).await.unwrap();
    join(host).await;
}

#[tokio::test]
async fn direct_canonical_receive_still_gets_each_original_unsolicited_notice() {
    for reader in [false, true] {
        let (mut peer, host, _) =
            controlled(Fault::SdkWorker(Traffic::Notices(Sequence::Direct))).await;
        if reader {
            peer.start_signaling_reader().unwrap();
        }
        for (index, kind) in KINDS.into_iter().enumerate() {
            let observed = peer.operation_get("original-send", scope()).await.unwrap();
            assert_eq!(observed.revision, index as u64 + 1);
            let frame = peer.receive().await.unwrap();
            assert_eq!(frame.kind(), kind);
            assert_eq!(frame.scope(Scope::Conversation), Some("conv_one"));
            assert_eq!(frame.scope(Scope::Session), Some("session_one"));
            assert_eq!(frame.scope(Scope::Reply), None);
        }
        peer.close();
        join(host).await;
    }
}

#[tokio::test]
async fn unsolicited_hints_cannot_hide_a_wrong_reply_scope_or_terminal_authentication() {
    for (mode, expected) in [
        (Sequence::Correlated, sdk::ErrorKind::Protocol),
        (Sequence::Revoke, sdk::ErrorKind::Authentication),
    ] {
        let (peer, host, _) = controlled(Fault::SdkWorker(Traffic::Notices(mode))).await;
        let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
        let original = client
            .restore(reference(), client.operation_kinds().message_send)
            .unwrap();
        let err = original.status(options()).await.unwrap_err();
        assert_eq!(err.kind, expected);
        let _ = client.close(options()).await;
        join(host).await;
    }
}

#[tokio::test]
async fn direct_canonical_receive_gets_the_notice_of_a_returning_consultation() {
    let (mut peer, host, _) =
        controlled(Fault::SdkWorker(Traffic::Notices(Sequence::Returning))).await;
    for revision in 1..=COUNT as u64 {
        let observed = peer.operation_get("original-send", scope()).await.unwrap();
        assert_eq!(observed.revision, revision);
        let frame = peer.receive().await.unwrap();
        let told = &frame.original()["payload"]["consultation"];
        assert_eq!(told["state"], "returning");
        assert_eq!(told["connection_id"], "agent-browser");
        assert_eq!(told["remote_continuing"], true);
    }
    // What this build does not know may matter to a newer reader.
    let mut later = returning();
    later["payload"]["consultation"]["muted"] = json!(true);
    peer.retain_unmatched_frame(Envelope::from_value(later).unwrap())
        .unwrap();
    assert_eq!(peer.events.len(), 1);
    peer.close();
    join(host).await;
}

// Exercise the worker fallback in isolation too. An exchange or subscription
// can still need an identically named frame. A future payload must remain intact.
#[tokio::test]
async fn worker_fallback_leaves_correlated_and_extended_messages_in_original_order() {
    let (mut peer, host, _) =
        controlled(Fault::SdkWorker(Traffic::Notices(Sequence::Direct))).await;
    for (index, kind) in KINDS.into_iter().enumerate() {
        peer.operation_get("original-send", scope()).await.unwrap();
        let frame = peer.receive().await.unwrap();
        assert_eq!(frame.kind(), kind);
        peer.retain_unmatched_frame(frame).unwrap();
        assert!(peer.events.is_empty(), "{kind}");
        assert_eq!(peer.event_bytes, 0);
        let mut reply = notice(index);
        reply["in_reply_to"] = json!("subscription");
        let mut extra = notice(index);
        extra["payload"]["future_notice"] = json!({"new":"unchanged"});
        let mut header = notice(index);
        header["future_envelope"] = json!(index);
        for value in [&reply, &extra, &header] {
            peer.retain_unmatched_frame(Envelope::from_value(value.clone()).unwrap())
                .unwrap();
        }
        assert_eq!(peer.events.len(), 3);
        for value in [reply, extra, header] {
            assert_eq!(peer.receive().await.unwrap().original(), &value);
        }
        assert_eq!(peer.event_bytes, 0);
    }
    let mut scoped = notice(0);
    scoped["operation_id"] = json!("operation");
    peer.retain_unmatched_frame(Envelope::from_value(scoped.clone()).unwrap())
        .unwrap();
    assert_eq!(peer.events.len(), 1);
    assert_eq!(peer.receive().await.unwrap().original(), &scoped);
    peer.close();
    join(host).await;
}

#[tokio::test]
async fn overflowing_with_durable_operation_receipts_fails_at_the_original_bound() {
    let (peer, host, _) = controlled(Fault::SdkWorker(Traffic::Notices(Sequence::Receipts))).await;
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let original = client
        .restore(reference(), client.operation_kinds().message_send)
        .unwrap();
    assert_eq!(MAX_BATCH_FRAMES, 128);
    for request in 1..=MAX_BATCH_FRAMES {
        let observed = original.status(options()).await.unwrap();
        assert_eq!(observed.revision, request as u64);
        assert_eq!(observed.state, sdk::OperationState::Unknown);
    }
    let failure = original.status(options()).await.unwrap_err();
    assert_eq!(failure.kind, sdk::ErrorKind::Protocol);
    assert_eq!(
        failure.operation.unwrap().operation_id.as_str(),
        "original-send"
    );
    let _ = client.close(options()).await;
    join(host).await;
}
