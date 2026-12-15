//! Use the signed reader and actual SDK worker for notice and loss races.
use super::*;

#[derive(Clone, Copy)]
pub(in crate::canonical) enum Case {
    DuringRead,
    Silent,
    Disconnect,
}

pub(in crate::canonical::tests) async fn notice(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    operation: &str,
    state: &str,
) {
    let mut frame = envelope(
        "operation.updated",
        json!({
            "operation_id":operation, "state":state, "revision":1
        }),
    );
    frame["cid"] = json!("conv_one");
    frame["operation_id"] = json!(operation);
    let bytes = serde_json::to_vec(&signer.sign(&frame).unwrap()).unwrap();
    Envelope::parse(&bytes).unwrap();
    writer
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .await
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
}

pub(super) async fn emit(
    case: Case,
    mut query: Envelope,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
) {
    for read in 1..=3 {
        assert_eq!(query.kind(), "operation.get");
        assert_eq!(query.original()["payload"]["operation_id"], "original-send");
        assert_eq!(query.scope(Scope::Conversation), Some("conv_one"));
        let state = if read == 3 { "ready" } else { "preparing" };
        write(
            writer,
            signer,
            &query,
            "operation.updated",
            json!({"operation_id":"original-send","state":state,"revision":1}),
        )
        .await;
        if matches!(case, Case::DuringRead) && read < 3 {
            // Both notices precede the ACK of their respective stale reads.
            // They must wake independently even though state and revision match.
            notice(writer, signer, "original-send", "preparing").await;
        }
        write(writer, signer, &query, "ack", json!({})).await;
        if read == 3 {
            return;
        }
        let mut length = [0; 4];
        match case {
            Case::Disconnect => {
                // Losing the final notification must wake a parked waiter.
                writer.finish().unwrap();
                return;
            }
            Case::Silent => {
                notice(writer, signer, "unrelated", "completed").await;
                assert!(
                    reader.read_exact(&mut length).await.is_err(),
                    "idle time or a different operation triggered a status retry"
                );
                return;
            }
            Case::DuringRead => {}
        }
        reader.read_exact(&mut length).await.unwrap();
        let size = u32::from_be_bytes(length) as usize;
        assert!(size > 0 && size <= MAX_ENVELOPE_BYTES);
        let mut bytes = vec![0; size];
        reader.read_exact(&mut bytes).await.unwrap();
        query = Envelope::parse(&bytes).unwrap();
    }
}

#[tokio::test]
async fn same_revision_progress_during_the_signed_read_is_not_lost() {
    let (peer, host, _) = controlled(Fault::SdkWorker(Traffic::Wait(Case::DuringRead))).await;
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let operation = client
        .restore(reference(), client.operation_kinds().message_send)
        .unwrap();
    let observed = operation.wait_until_ready(options()).await.unwrap();
    assert_eq!(observed.state, sdk::OperationState::Ready);
    assert_eq!(observed.revision, 1);
    client.close(options()).await.unwrap();
    host.await.unwrap();
}

#[tokio::test]
async fn authority_expiry_or_peer_loss_ends_the_original_wait_without_a_probe() {
    for (case, expected) in [
        (Case::Silent, sdk::ErrorKind::Authentication),
        (Case::Disconnect, sdk::ErrorKind::TransportUncertain),
    ] {
        let (mut peer, host, _) = controlled(Fault::SdkWorker(Traffic::Wait(case))).await;
        if matches!(case, Case::Silent) {
            peer.authenticated_until = chrono::Utc::now() + chrono::Duration::milliseconds(500);
        }
        let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
        let operation = client
            .restore(reference(), client.operation_kinds().message_send)
            .unwrap();
        let error = operation.wait_until_ready(options()).await.unwrap_err();
        assert_eq!(error.kind, expected);
        assert_eq!(error.certainty, sdk::Certainty::ReadOnly);
        assert_eq!(
            error.operation.unwrap().operation_id.as_str(),
            "original-send"
        );
        client.close(options()).await.unwrap();
        host.await.unwrap();
    }
}
