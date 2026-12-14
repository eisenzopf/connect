//! Two Sessions can submit the same public name before either offer is live.
//! A delayed callback belongs to the exact signed request.
use super::*;

pub(in crate::canonical::tests::sdk_native) async fn emit(
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
    first: &Envelope,
    mut answer: Value,
    callback: Value,
) {
    let second = read(reader).await;
    assert_eq!(second.kind(), "connection.offer");
    assert_eq!(second.scope(Scope::Operation), Some("native-second"));
    assert_eq!(
        second.scope(Scope::Connection),
        first.scope(Scope::Connection)
    );
    assert_eq!(second.scope(Scope::Session), Some("sibling"));
    let setup = &mut answer["substrate_setup"];
    setup["offer_id"] = json!(second.id());
    for port in setup["streams"].as_array_mut().unwrap() {
        port["stream_local_id"] = json!(port["stream_local_id"].as_u64().unwrap() + 100);
    }
    let mut second_payload = callback.clone();
    second_payload["substrate_setup"] = setup.clone();
    write(writer, signer, &second, "connection.answer", answer, true).await;
    let barrier = read(reader).await;
    assert_eq!(barrier.kind(), "operation.get");
    assert_eq!(
        barrier.original()["payload"]["operation_id"],
        "native-second"
    );
    let confirm = write(
        writer,
        signer,
        &second,
        "connection.offer",
        second_payload,
        false,
    )
    .await;
    status_for(writer, signer, &barrier, "preparing", "native-second").await;
    let arrived = read(reader).await;
    assert_eq!(arrived.kind(), "connection.answer");
    assert_eq!(arrived.scope(Scope::Operation), Some("native-second"));
    assert_eq!(arrived.scope(Scope::Reply), Some(confirm.id()));
    assert_eq!(arrived.scope(Scope::Session), Some("sibling"));
    let last = read(reader).await;
    assert_eq!(last.kind(), "operation.get");
    assert_eq!(last.original()["payload"]["operation_id"], "native-second");
    write(writer, signer, first, "connection.offer", callback, false).await;
    status_for(writer, signer, &last, "completed", "native-second").await;
    let old = read(reader).await;
    assert_eq!(old.kind(), "operation.get");
    assert_eq!(old.original()["payload"]["operation_id"], "native-original");
    status(writer, signer, &old, "failed").await;
}

#[tokio::test]
async fn a_withdrawn_offer_cannot_steal_the_siblings_identically_named_confirmation() {
    let (client, terminal, host) = client(Case::ReusedPendingName).await;
    let sibling = client
        .conversation_by_id("conv_one".parse().unwrap())
        .session_by_id("sibling".parse().unwrap());
    let id: sdk::ConnectionId = "connection_one".parse().unwrap();
    let old = terminal
        .offer_connection(id.clone(), offered(), mutation())
        .await
        .unwrap();
    assert_eq!(
        old.status(options()).await.unwrap().state,
        sdk::OperationState::Preparing
    );
    let mut end = mutation();
    end.operation_id = "end-original".parse().unwrap();
    terminal
        .end(
            200,
            "done".into(),
            sdk::TopologyRevision::try_from(3).unwrap(),
            end,
        )
        .await
        .unwrap();
    let mut next = mutation();
    next.operation_id = "native-second".parse().unwrap();
    let new = sibling
        .offer_connection(id.clone(), offered(), next)
        .await
        .unwrap();
    assert_eq!(
        new.status(options()).await.unwrap().state,
        sdk::OperationState::Preparing
    );
    assert_eq!(
        new.status(options()).await.unwrap().state,
        sdk::OperationState::Completed
    );
    assert_eq!(
        old.status(options()).await.unwrap().state,
        sdk::OperationState::Failed
    );
    let live = sibling
        .connection_by_id(id.clone())
        .native_negotiation()
        .unwrap()
        .unwrap();
    assert_eq!(live.streams[0].stream_local_id, Some(107));
    assert!(
        matches!(terminal.connection_by_id(id).native_negotiation(),Err(e) if e.kind==sdk::ErrorKind::Protocol)
    );
    close(client, host).await;
}
