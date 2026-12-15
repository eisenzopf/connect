//! Signed, controlled Conversation receipts. After the initial mutation every
//! subsequent wire request must be a fresh authorized read of the same ID.
use super::*;

#[derive(Clone, Copy)]
pub(in crate::canonical) enum Case {
    Close,
    WrongReason,
    WrongCode,
    FractionalTime,
    Read,
    ManagedRead,
}

async fn status(
    reader: &mut quinn::RecvStream,
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    payload: Value,
) {
    let mut length = [0; 4];
    reader.read_exact(&mut length).await.unwrap();
    let n = u32::from_be_bytes(length) as usize;
    assert!(n <= MAX_ENVELOPE_BYTES);
    let mut bytes = vec![0; n];
    reader.read_exact(&mut bytes).await.unwrap();
    let request = Envelope::parse(&bytes).unwrap();
    assert_eq!(request.kind(), "operation.get");
    assert_eq!(request.scope(Scope::Operation), None);
    assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
    assert_eq!(request.original()["payload"]["operation_id"], "original");
    write(writer, signer, &request, "operation.updated", payload).await;
    write(
        writer,
        signer,
        &request,
        "ack",
        json!({"details":{"reply_complete":true}}),
    )
    .await;
}

pub(super) async fn emit(
    case: Case,
    first: Envelope,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
) {
    assert_eq!(first.scope(Scope::Conversation), Some("conv_one"));
    assert_eq!(first.scope(Scope::Operation), Some("original"));
    assert_eq!(first.scope(Scope::Session), None);
    assert_eq!(first.scope(Scope::Connection), None);
    if matches!(case, Case::Read | Case::ManagedRead) {
        assert_eq!(first.kind(), "message.read");
        assert_eq!(
            first.original()["payload"],
            json!({"msg_id":"message","read_at":"2026-01-01T00:00:00Z"})
        );
        let details = json!({"message_id":"message","participant_id":"bob","membership_epoch":2,"recorded":null});
        let mut data = details.clone();
        data["conversation_id"] = json!("conv_one");
        let mut good = json!({"operation_id":"original","state":"completed","revision":0,
            "result":{"kind":"receipt_acknowledged","data":data}});
        write(writer, signer, &first, "operation.updated", good.clone()).await;
        write(writer, signer, &first, "ack", json!({"details":details})).await;
        good["command_type"] = json!("message_receipt");
        good["record_id"] = json!("record");
        let mut changed = good.clone();
        changed["result"]["data"]["membership_epoch"] = json!(3);
        status(reader, writer, signer, changed.clone()).await;
        if matches!(case, Case::ManagedRead) {
            status(reader, writer, signer, good).await;
            return;
        }
        for (key, value) in [
            ("message_id", "foreign"),
            ("participant_id", "alice"),
            ("recorded", "read"),
        ] {
            let mut wrong = good.clone();
            wrong["result"]["data"][key] = json!(value);
            status(reader, writer, signer, wrong).await;
        }
        let mut contradiction = good.clone();
        contradiction["problem"] = json!({"code":"failed"});
        status(reader, writer, signer, contradiction).await;
        status(reader, writer, signer, good.clone()).await;
        status(reader, writer, signer, good).await;
        status(reader, writer, signer, changed).await;
        return;
    }

    assert_eq!(first.kind(), "conversation.close");
    assert_eq!(first.expected_revision(), Some(2));
    assert_eq!(
        first.original()["payload"],
        json!({"reason_code":486,"reason":"done"})
    );
    let code = if matches!(case, Case::WrongCode) {
        200
    } else {
        486
    };
    let reason = if matches!(case, Case::WrongReason) {
        "other"
    } else {
        "done"
    };
    let at = if matches!(case, Case::FractionalTime) {
        "2026-01-01T00:00:00.001Z"
    } else {
        "2026-01-01T00:00:00Z"
    };
    let receipt = connect_protocol::transitions::MutationReceipt::committed(
        "original".into(),
        "conv_one".into(),
    );
    let room = json!({"id":"conv_one","tenant_id":"tenant","policy":"persistent","participants":[],
        "opened_at":1767225500,"revision":3,"closed":true,"closed_at":1767225600,
        "reason_code":code,"reason":reason,"receipt":receipt});
    write(
        writer,
        signer,
        &first,
        "conversation.closed",
        json!({"reason_code":code,"reason":reason,"closed_at":at}),
    )
    .await;
    write(
        writer,
        signer,
        &first,
        "ack",
        json!({"details":{"reply_complete":true,"conversation":room}}),
    )
    .await;
    if matches!(case, Case::Close) {
        let good = json!({"operation_id":"original","command_type":"close","record_id":"record",
            "state":"completed","revision":0,"result":{"kind":"conversation","data":room}});
        let mut wrong = good.clone();
        wrong["result"]["data"]["reason"] = json!("changed");
        status(reader, writer, signer, wrong).await;
        status(reader, writer, signer, good).await;
    }
}

async fn setup(case: Case) -> (Client, tokio::task::JoinHandle<()>) {
    let (peer, host, _) = controlled(Fault::SdkWorker(Traffic::Conversation(case))).await;
    (
        Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap(),
        host,
    )
}
fn mutation() -> MutationOptions {
    MutationOptions {
        operation_id: "original".parse().unwrap(),
        request: options(),
        extensions: None,
    }
}
async fn finish(client: Client, host: tokio::task::JoinHandle<()>) {
    client.close(options()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), host)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn matching_fact_and_ack_cannot_replace_the_requested_close() {
    for case in [
        Case::WrongReason,
        Case::WrongCode,
        Case::FractionalTime,
        Case::Close,
    ] {
        let (client, host) = setup(case).await;
        let room = client.conversation_by_id("conv_one".parse().unwrap());
        let result = room
            .close(
                sdk::ConversationCloseOptions {
                    expected_revision: Some(2u64.try_into().unwrap()),
                    reason_code: Some(486),
                    reason: Some("done".into()),
                },
                mutation(),
            )
            .await;
        if matches!(case, Case::Close) {
            let handle = result.unwrap();
            assert_eq!(
                handle.clone().status(options()).await.unwrap_err().kind,
                sdk::ErrorKind::Protocol
            );
            assert_eq!(handle.wait(options()).await.unwrap().value.id(), room.id());
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.kind, sdk::ErrorKind::Protocol);
            assert_eq!(error.certainty, sdk::Certainty::Uncertain);
            assert_eq!(error.operation.unwrap().operation_id.as_str(), "original");
        }
        finish(client, host).await;
    }
}

#[tokio::test]
async fn live_and_restored_handles_reject_changed_read_evidence_and_completion_with_problem() {
    let (client, host) = setup(Case::Read).await;
    let room = client.conversation_by_id("conv_one".parse().unwrap());
    let handle = room
        .report_read(
            "message".parse().unwrap(),
            "2026-01-01T00:00:00Z".into(),
            mutation(),
        )
        .await
        .unwrap();
    let saved = handle.reference_json();
    assert_eq!(
        saved,
        json!({"schema":"connect-operation-reference/1","operation_id":"original",
        "command":"message.read","scope":{"conversation_id":"conv_one"}})
    );
    for _ in 0..5 {
        let err = handle.clone().status(options()).await.unwrap_err();
        assert_eq!(err.kind, sdk::ErrorKind::Protocol);
        assert_eq!(err.certainty, sdk::Certainty::ReadOnly);
    }
    let good = handle.wait(options()).await.unwrap().value;
    assert_eq!(good.membership_epoch, 2);
    assert_eq!(good.recorded, None);
    let restored = client
        .restore(saved.clone(), client.operation_kinds().message_read)
        .unwrap();
    assert!(restored.wait(options()).await.unwrap().value == good);
    assert_eq!(
        restored.status(options()).await.unwrap_err().kind,
        sdk::ErrorKind::Protocol
    );
    assert_eq!(restored.reference_json(), saved);
    finish(client, host).await;
}

#[tokio::test]
async fn managed_read_keeps_the_acknowledgement_outside_the_portable_reference() {
    let (client, host) = setup(Case::ManagedRead).await;
    let request =
        |action| serde_json::from_value(json!({"timeout_ms":3000,"action":action})).unwrap();
    let original = sdk::helper::execute(&client, request(json!({"type":"message_read","conversation_id":"conv_one",
        "message_id":"message","read_at":"2026-01-01T00:00:00Z","mutation":{"operation_id":"original"}}))).await.unwrap();
    assert_eq!(
        original["acknowledgement"],
        json!({"conversationId":"conv_one","messageId":"message",
        "participantId":"bob","membershipEpoch":2,"recorded":null})
    );
    assert!(original["reference"].get("acknowledgement").is_none());
    let mut action = json!({"type":"operation","reference":original["reference"],"kind":"message_read",
        "action":{"type":"status"},"acknowledgement":original["acknowledgement"]});
    let mut invalid = action.clone();
    invalid["acknowledgement"] = Value::Null;
    assert_eq!(
        sdk::helper::execute(&client, request(invalid))
            .await
            .unwrap_err()
            .kind,
        sdk::ErrorKind::Validation
    );
    assert_eq!(
        sdk::helper::execute(&client, request(action.clone()))
            .await
            .unwrap_err()
            .kind,
        sdk::ErrorKind::Protocol
    );
    action["action"]["type"] = json!("wait");
    let result = sdk::helper::execute(&client, request(action))
        .await
        .unwrap();
    assert_eq!(result["value"], original["acknowledgement"]);
    finish(client, host).await;
}
