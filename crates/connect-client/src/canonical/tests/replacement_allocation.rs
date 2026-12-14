//! Signed replies on a real QUIC stream. A plausible ACK alone cannot prove
//! the target was allocated to the original replacement.
use super::*;
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};
use sdk_movements::write;

#[derive(Clone, Copy, Debug)]
pub(in crate::canonical) enum Case {
    Valid,
    OtherRecord,
    GenericProgress,
    OtherOperation,
    OtherCommand,
    OtherTopology,
    StaleRevision,
    Accepted,
    PrematureResult,
    Problem,
    Duplicate,
    AckOnly,
    MissingAck,
}

fn preparing() -> Value {
    json!({
        "operation_id":"move", "record_id":"record_one",
        "command_type":"connection.replace", "expected_revision":7,
        "state":"preparing", "revision":2
    })
}

pub(super) async fn emit(
    case: Case,
    request: &Envelope,
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
) {
    assert_eq!(request.kind(), "connection.offer");
    assert_eq!(request.scope(Scope::Operation), Some("move"));
    assert_eq!(
        request.scope(Scope::Connection),
        Some("replacement_record_one")
    );
    assert_eq!(request.expected_revision(), Some(0));
    assert_eq!(
        request.original()["payload"]["replacement_preparation"],
        json!({"profile":"connect-replacement-preparation-v1","operation_record_id":"record_one"})
    );
    let mut update = preparing();
    match case {
        Case::OtherRecord => update["record_id"] = json!("record_two"),
        Case::GenericProgress => {
            // A generic update is valid UCTP but cannot attribute a replacement.
            update.as_object_mut().unwrap().remove("command_type");
            update.as_object_mut().unwrap().remove("record_id");
        }
        Case::OtherOperation => update["operation_id"] = json!("another_move"),
        Case::OtherCommand => update["command_type"] = json!("session.handoff"),
        Case::OtherTopology => update["expected_revision"] = json!(8),
        Case::StaleRevision => update["revision"] = json!(1),
        Case::Accepted => update["state"] = json!("accepted"),
        Case::PrematureResult => {
            update["state"] = json!("completed");
            update["result"] = json!({"generation":2});
        }
        Case::Problem => update["problem"] = json!({"code":"forbidden"}),
        Case::Duplicate => {
            write(writer, signer, request, "operation.updated", update.clone()).await;
        }
        Case::AckOnly | Case::MissingAck | Case::Valid => {}
    }
    if !matches!(case, Case::AckOnly) {
        write(writer, signer, request, "operation.updated", update).await;
    }
    if matches!(case, Case::MissingAck) {
        writer.finish().unwrap();
    } else {
        write(
            writer,
            signer,
            request,
            "ack",
            json!({"details":{"reply_complete":true}}),
        )
        .await;
    }
}

async fn allocate(case: Case) -> Result<payloads::OperationUpdated> {
    let (mut client, server, _) = controlled(Fault::ReplacementAllocation(case)).await;
    let command = TransitionCommand {
        operation_id: "move".into(),
        conversation_id: "conv_one".into(),
        session_id: "session_one".into(),
        connection_id: Some("old".into()),
        expected_revision: 7,
        intent: TransitionIntent::Replace {
            endpoint_id: Some("phone".into()),
            candidate_connid: None,
            retained_connid: "remote".into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let offer = json!({"substrate":"quic","capabilities":{},"streams_offered":[
        {"id":"voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}
    ]});
    let outcome = client
        .allocate_native_replacement_target(
            &command,
            &serde_json::from_value(preparing()).unwrap(),
            serde_json::from_value(offer).unwrap(),
        )
        .await;
    client.close();
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    outcome
}

#[tokio::test]
async fn only_the_original_preparing_record_and_ack_confirm_allocation() {
    let valid = allocate(Case::Valid).await.unwrap();
    assert_eq!(serde_json::to_value(valid).unwrap(), preparing());
    assert!(matches!(
        allocate(Case::MissingAck).await,
        Err(ClientError::Transport | ClientError::Protocol)
    ));
    let mut accepted = Vec::new();
    for case in [
        Case::OtherRecord,
        Case::GenericProgress,
        Case::OtherOperation,
        Case::OtherCommand,
        Case::OtherTopology,
        Case::StaleRevision,
        Case::Accepted,
        Case::PrematureResult,
        Case::Problem,
        Case::Duplicate,
        Case::AckOnly,
    ] {
        match allocate(case).await {
            Err(ClientError::Protocol) => {}
            Ok(_) => accepted.push(case),
            Err(error) => panic!("{case:?} failed for an unrelated reason {error:?}"),
        }
    }
    assert!(
        accepted.is_empty(),
        "invalid replies accepted: {accepted:?}"
    );
}
