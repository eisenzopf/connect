use super::*;
use crate::canonical::tests::{controlled, Fault};

async fn next(reader: &mut quinn::RecvStream) -> Envelope {
    let mut size = [0; 4];
    reader.read_exact(&mut size).await.unwrap();
    let size = u32::from_be_bytes(size) as usize;
    assert!(size <= MAX_ENVELOPE_BYTES);
    let mut data = vec![0; size];
    reader.read_exact(&mut data).await.unwrap();
    Envelope::parse(&data).unwrap()
}

async fn reply(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    request: &Envelope,
    payload: Value,
) {
    for (kind, body) in [("operation.updated", payload), ("ack", json!({}))] {
        let mut frame = envelope(kind, body);
        frame["in_reply_to"] = json!(request.id());
        for field in ["cid", "sid", "connid", "operation_id"] {
            if let Some(id) = request.original().get(field) {
                frame[field] = id.clone();
            }
        }
        let signed = serde_json::to_vec(&signer.sign(&frame).unwrap()).unwrap();
        writer
            .write_all(&(signed.len() as u32).to_be_bytes())
            .await
            .unwrap();
        writer.write_all(&signed).await.unwrap();
    }
}

pub(super) async fn emit(
    peer: &quinn::Connection,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
) {
    // Each receipt is an actual authenticated reply to this specific query.
    for old in ["other", "connection"] {
        let read = next(reader).await;
        assert_eq!(read.kind(), "operation.get");
        assert_eq!(read.scope(Scope::Connection), Some(old));
        let mut result: Value = serde_json::from_str(include_str!(
            "../../../../../../../sdk/tests/fixtures/native_move_activation.json"
        ))
        .unwrap();
        result["replaces"] = json!(old);
        result["retired_connection_ids"] = json!([old]);
        result["native_activation"]["source_connection_id"] = json!(old);
        result["native_activation"]["operation_id"] = json!(old);
        let record = format!("record_{old}");
        result["native_activation"]["operation_record_id"] = json!(record);
        reply(
            writer,
            signer,
            &read,
            json!({"operation_id":old,"record_id":record,"expected_revision":3,
            "command_type":"connection.replace","state":"completed","revision":2,"result":result}),
        )
        .await;
        if old == "other" {
            assert_eq!(
                peer.read_datagram().await.unwrap().as_ref(),
                paced_audio(41)
            );
        }
    }
    peer.send_datagram(paced_video(1).into()).unwrap();
    let counts = next(reader).await;
    assert_eq!(counts.original()["payload"]["operation_id"], "wire");
    let mut late_media = 0;
    let mut late_pli = 0;
    let until = Instant::now() + Duration::from_millis(180);
    while let Ok(Ok(bytes)) = tokio::time::timeout_at(until, peer.read_datagram()).await {
        if observe_video_feedback_datagram(&bytes).is_ok() {
            late_pli += 1;
        } else {
            assert_eq!(bytes.as_ref(), paced_audio(42));
            late_media += 1;
        }
    }
    reply(
        writer,
        signer,
        &counts,
        json!({"operation_id":"wire","state":"completed","revision":1,
        "command_type":"message.send","result":{"late_media":late_media,"late_pli":late_pli}}),
    )
    .await;
    let _ = peer.closed().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn authenticated_completed_movement_retires_raw_media_and_pli_only_for_the_old_owner() {
    let (mut client, server, _) = controlled(Fault::NativeVideoIo).await;
    client.start_signaling_reader().unwrap();
    let request = command_value("connection.offer", original(), scope()).unwrap();
    client
        .native_video
        .begin(request["id"].as_str().unwrap().into(), scope(), original())
        .unwrap();
    client.write(request, true).await.unwrap();
    assert_eq!(client.receive().await.unwrap().kind(), "connection.answer");
    let callback = client.receive().await.unwrap();
    let expected = {
        let guard = client.native_video.state.lock().unwrap();
        protocol(guard.as_ref().unwrap().negotiating.confirmation(&callback)).unwrap()
    };
    client
        .answer_connection_offer(&callback, expected, &scope())
        .await
        .unwrap();
    let mut io = client.claim_native_video_datagrams().unwrap();
    let first = io.receive().await.unwrap();
    assert_eq!(first.bytes, video());
    let original_epoch = first.video_epoch.unwrap();
    assert_eq!(io.receive().await.unwrap().bytes, audio());
    io.send(&paced_audio(249)).unwrap();
    let scoped = |id: &str| CommandScope {
        conversation_id: Some("room".into()),
        session_id: Some("session".into()),
        connection_id: Some(id.into()),
        ..Default::default()
    };
    client
        .operation_get("other", scoped("other"))
        .await
        .unwrap();
    assert!(io
        .is_current_video_receive_epoch(7, &original_epoch)
        .unwrap());
    io.send(&paced_audio(41)).unwrap();
    client
        .operation_get("connection", scoped("connection"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(110)).await;
    let publication = io.send(&paced_audio(42));
    let _ = io.retry_waiting_receivers();
    let decoded = io.receive().await;
    let seen = client
        .operation_get("wire", scoped("connection"))
        .await
        .unwrap()
        .result
        .unwrap();
    client.close();
    drop(io);
    client.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        seen,
        json!({"late_media":0,"late_pli":0}),
        "retired raw owner physically reached the original QUIC peer"
    );
    assert!(matches!(publication, Err(ClientError::Transport)));
    assert!(matches!(decoded, Err(ClientError::Transport)));
}
