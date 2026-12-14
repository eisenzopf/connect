//! Delay an original confirmation callback until after the End receipt.
use super::*;

pub(in crate::canonical::tests::sdk_native) async fn after_end(
    signer: &Sig9421Signer,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    barrier: Envelope,
    callback: Envelope,
) {
    assert_eq!(barrier.kind(), "operation.get");
    status(writer, signer, &barrier, "preparing").await;
    // The barrier's reply is behind the callback on the same reliable
    // stream. A signed confirmation must be before the next request, if any.
    let first = read(reader).await;
    let (confirmed, query) = if first.kind() == "connection.answer" {
        assert_eq!(first.scope(Scope::Reply), Some(callback.id()));
        assert_eq!(first.scope(Scope::Operation), Some("native-original"));
        assert_eq!(first.scope(Scope::Connection), Some("connection_one"));
        (true, read(reader).await)
    } else {
        (false, first)
    };
    assert_eq!(query.kind(), "operation.get");
    status(
        writer,
        signer,
        &query,
        if confirmed { "completed" } else { "failed" },
    )
    .await;
}

async fn exercise(mode: Mode, same: bool) {
    let (client, terminal, host) = client(Case::OfferAtEnd(mode)).await;
    let session = if same {
        terminal.clone()
    } else {
        client
            .conversation_by_id("conv_one".parse().unwrap())
            .session_by_id("sibling".parse().unwrap())
    };
    let id: sdk::ConnectionId = "connection_one".parse().unwrap();
    let handle = session.connection_by_id(id.clone());
    let pending = session
        .offer_connection(id, offered(), mutation())
        .await
        .unwrap();
    assert_eq!(
        pending.status(options()).await.unwrap().state,
        sdk::OperationState::Preparing
    );
    assert!(handle.native_negotiation().unwrap().is_none());
    let refused = matches!(mode, Mode::WrongState | Mode::Contradiction);
    if matches!(mode, Mode::Recovery) {
        let reference = json!({"schema":"connect-operation-reference/1","operation_id":"end-original","command":"session.end","scope":{"conversation_id":"conv_one","session_id":"session_one"}});
        let operation = client
            .restore(reference, client.operation_kinds().session_end)
            .unwrap();
        let receipt = operation.status(options()).await.unwrap();
        assert_eq!(receipt.record_id.unwrap().as_str(), "record-original");
        assert_eq!(receipt.state, sdk::OperationState::Completed);
    } else {
        let mut m = mutation();
        m.operation_id = "end-original".parse().unwrap();
        let confirmation = terminal
            .end(
                200,
                "done".into(),
                sdk::TopologyRevision::try_from(3).unwrap(),
                m,
            )
            .await;
        match mode {
            Mode::WrongState => {
                assert!(matches!(confirmation, Err(e) if e.kind==sdk::ErrorKind::Protocol))
            }
            Mode::Contradiction => {
                assert!(matches!(confirmation, Err(e) if e.certainty==sdk::Certainty::Refused))
            }
            _ => {
                confirmation.unwrap();
            }
        }
    }
    let withdrawn = same && !refused;
    assert!(handle.native_negotiation().unwrap().is_none());
    assert_eq!(
        pending.status(options()).await.unwrap().state,
        sdk::OperationState::Preparing
    );
    let final_status = pending.status(options()).await.unwrap();
    assert_eq!(
        final_status.state,
        if withdrawn {
            sdk::OperationState::Failed
        } else {
            sdk::OperationState::Completed
        },
        "unexpected signed confirmation"
    );
    assert_eq!(handle.native_negotiation().unwrap().is_none(), withdrawn);
    close(client, host).await;
}

#[tokio::test]
async fn a_terminal_session_cannot_confirm_a_delayed_original_offer() {
    exercise(Mode::Direct, true).await;
}

#[tokio::test]
async fn an_unconfirmed_sibling_still_confirms_its_original_offer() {
    exercise(Mode::Direct, false).await;
    exercise(Mode::Recovery, false).await;
}

#[tokio::test]
async fn recovered_terminal_session_refuses_the_delayed_offer() {
    exercise(Mode::Recovery, true).await;
}

#[tokio::test]
async fn a_refused_or_invalid_end_keeps_the_pending_offer() {
    exercise(Mode::WrongState, true).await;
    exercise(Mode::Contradiction, true).await;
}
