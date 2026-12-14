//! Exact signed Session terminal receipts over an established native SDK binding.
mod observation;
pub(super) mod pending;
pub(super) mod same_name;
use super::*;
#[derive(Clone, Copy, Debug)]
pub(in crate::canonical) enum Mode {
    Direct,
    AbsentRecord,
    PartialRecord,
    Observed(observation::Step),
    Delayed,
    WrongState,
    WrongReason,
    WrongRevision,
    ForeignSession,
    ForeignOperation,
    Contradiction,
    Recovery,
    ForeignRecord,
    ForeignCommand,
}

pub(super) async fn emit(
    mode: Mode,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
    signal: &Notify,
) {
    let mut request = read(reader).await;
    let recovering = matches!(
        mode,
        Mode::Recovery | Mode::ForeignRecord | Mode::ForeignCommand
    );
    if recovering {
        assert_eq!(request.kind(), "operation.get");
        assert_eq!(
            request.original()["payload"]["operation_id"],
            "end-original"
        );
        if matches!(mode, Mode::ForeignRecord) {
            write(writer,signer,&request,"operation.updated",json!({"operation_id":"end-original","command_type":"session.end","record_id":"record-original","revision":1,"expected_revision":3,"state":"preparing"}),true).await;
            write(writer, signer, &request, "ack", json!({}), true).await;
            request = read(reader).await;
            assert_eq!(request.kind(), "operation.get");
        }
    } else {
        assert_eq!(request.kind(), "session.end");
        assert_eq!(request.scope(Scope::Operation), Some("end-original"));
        assert_eq!(request.original()["expected_revision"], 3);
        assert_eq!(request.original()["payload"]["reason"], "done");
    }
    assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
    assert_eq!(request.scope(Scope::Session), Some("session_one"));
    assert!(request.scope(Scope::Connection).is_none());
    let mut update = json!({
        "operation_id":"end-original","state":"completed","revision":2,
        "result":{"kind":"session_control","data":{
            "operation_id":"end-original","action":"session.end",
            "session":{"id":"session_one","conversation_id":"conv_one",
                "state":"ended","media":["audio","video","data"],"intent":"test",
                "capabilities_offer":null,"codec_preferences":[],"is_main":false,
                "revision":15,"topology_revision":4,"created_at":1,"updated_at":3,
                "ended_reason":"done"}
        }}
    });
    if let Mode::Observed(step) = mode {
        return observation::emit(step, writer, reader, signer, request, update).await;
    }
    if !matches!(mode, Mode::AbsentRecord) {
        update["record_id"] = json!("record-original");
        update["command_type"] = json!("session.end");
        update["expected_revision"] = json!(3);
    }
    if matches!(mode, Mode::PartialRecord) {
        update
            .as_object_mut()
            .unwrap()
            .remove("expected_revision")
            .unwrap();
    }
    let result = &mut update["result"]["data"];
    match mode {
        Mode::WrongState => result["session"]["state"] = json!("active"),
        Mode::WrongReason => result["session"]["ended_reason"] = json!("other"),
        Mode::WrongRevision => result["session"]["topology_revision"] = json!(6),
        Mode::ForeignSession => result["session"]["id"] = json!("sibling"),
        Mode::ForeignOperation => result["operation_id"] = json!("other"),
        Mode::ForeignRecord => update["record_id"] = json!("other-record"),
        Mode::ForeignCommand => update["command_type"] = json!("session.accept"),
        _ => (),
    }
    write(writer, signer, &request, "operation.updated", update, true).await;
    if matches!(mode, Mode::Delayed) {
        signal.notify_one();
        let before = read(reader).await;
        assert_eq!(before.kind(), "operation.get");
        assert_eq!(
            before.original()["payload"]["operation_id"],
            "native-original"
        );
        status(writer, signer, &before, "completed").await;
        let after = read(reader).await;
        assert_eq!(after.kind(), "operation.get");
        assert_eq!(
            after.original()["payload"]["operation_id"],
            "native-original"
        );
        write(writer, signer, &request, "ack", json!({}), true).await;
        status(writer, signer, &after, "completed").await;
    } else if matches!(mode, Mode::Contradiction) {
        write(
            writer,
            signer,
            &request,
            "error",
            json!({"code":409,"category":"application","reason":"conflict"}),
            true,
        )
        .await;
    } else {
        write(writer, signer, &request, "ack", json!({}), true).await;
    }
}

async fn exercise(mode: Mode) {
    let (c, session, host) = client(Case::SessionEnd(mode)).await;
    let connection = end::ready(&session).await;
    let success = matches!(mode, Mode::Direct | Mode::Recovery);
    let outcome = if matches!(
        mode,
        Mode::Recovery | Mode::ForeignRecord | Mode::ForeignCommand
    ) {
        let reference = json!({"schema":"connect-operation-reference/1","operation_id":"end-original","command":"session.end","scope":{"conversation_id":"conv_one","session_id":"session_one"}});
        let operation = c
            .restore(reference, c.operation_kinds().session_end)
            .unwrap();
        if matches!(mode, Mode::ForeignRecord) {
            let prior = operation.status(options()).await.unwrap();
            assert_eq!(prior.state, sdk::OperationState::Preparing);
            assert_eq!(prior.record_id.unwrap().as_str(), "record-original");
            assert!(connection.native_negotiation().unwrap().is_some());
        }
        operation.status(options()).await.map(|receipt| {
            assert_eq!(receipt.record_id.unwrap().as_str(), "record-original");
            assert_eq!(receipt.state, sdk::OperationState::Completed);
        })
    } else {
        let mut m = mutation();
        m.operation_id = "end-original".parse().unwrap();
        session
            .end(
                200,
                "done".into(),
                sdk::TopologyRevision::try_from(3).unwrap(),
                m,
            )
            .await
            .map(|_| ())
    };
    if success {
        outcome.unwrap();
    } else {
        let error = outcome.unwrap_err();
        if matches!(mode, Mode::Contradiction) {
            assert_eq!(error.certainty, sdk::Certainty::Refused);
        } else {
            assert_eq!(error.kind, sdk::ErrorKind::Protocol, "{mode:?}");
        }
    }
    assert_eq!(
        connection.native_negotiation().unwrap().is_none(),
        success,
        "{mode:?}"
    );
    close(c, host).await;
}

#[tokio::test]
async fn exact_direct_session_end_ack_retires_its_original_native_binding() {
    exercise(Mode::Direct).await;
}

#[tokio::test]
async fn recovered_session_end_requires_the_same_owner_record_and_command() {
    for mode in [Mode::ForeignRecord, Mode::ForeignCommand, Mode::Recovery] {
        exercise(mode).await;
    }
}

#[tokio::test]
async fn nonterminal_or_conflicting_session_completion_cannot_revoke_native_routes() {
    for mode in [
        Mode::ForeignSession,
        Mode::ForeignOperation,
        Mode::WrongRevision,
        Mode::Contradiction,
        Mode::WrongState,
        Mode::WrongReason,
    ] {
        exercise(mode).await;
    }
}

#[tokio::test]
async fn dropped_end_waiter_keeps_media_until_ack_then_wakes_the_original_data_reader() {
    use std::future::{poll_fn, Future};
    let (peer, host, signal) = controlled(Fault::SdkNative(Case::SessionEnd(Mode::Delayed))).await;
    let c = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let s = c
        .conversation_by_id("conv_one".parse().unwrap())
        .session_by_id("session_one".parse().unwrap());
    let offer = s
        .offer_connection("connection_one".parse().unwrap(), offered(), mutation())
        .await
        .unwrap();
    assert_eq!(
        offer.status(options()).await.unwrap().state,
        sdk::OperationState::Preparing
    );
    let connection = offer.wait(options()).await.unwrap().value;
    let stream = connection.stream_by_id("data".parse().unwrap());
    let (start, ready) = tokio::sync::oneshot::channel();
    let data = tokio::spawn(async move {
        let request = stream.receive_data(options());
        tokio::pin!(request);
        let mut parked = Some(start);
        poll_fn(|cx| {
            let result = request.as_mut().poll(cx);
            if let Some(parked) = parked.take() {
                assert!(result.is_pending());
                parked.send(()).unwrap();
            }
            result
        })
        .await
    });
    ready.await.unwrap();
    let mut m = mutation();
    m.operation_id = "end-original".parse().unwrap();
    let cancellation = m.request.signal.clone();
    let request = s.end(
        200,
        "done".into(),
        sdk::TopologyRevision::try_from(3).unwrap(),
        m,
    );
    tokio::pin!(request);
    tokio::select! { _=&mut request=>panic!("no ACK yet"),_=signal.notified()=>{} }
    cancellation.cancel();
    let Err(cancelled) = request.await else {
        panic!("cancelled waiter")
    };
    assert_eq!(cancelled.certainty, sdk::Certainty::Uncertain);
    assert_eq!(cancelled.kind, sdk::ErrorKind::Cancelled);
    // These two reads are ordered on the same signed stream, one before the
    // ACK and one after. Neither is a Session end request or status read.
    offer.status(options()).await.unwrap();
    assert!(!data.is_finished());
    assert!(connection.native_negotiation().unwrap().is_some());
    offer.status(options()).await.unwrap();
    assert!(connection.native_negotiation().unwrap().is_none());
    let observed = tokio::time::timeout(Duration::from_millis(500), data)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(observed,Err(error) if error.kind==sdk::ErrorKind::Unsupported));
    close(c, host).await;
}

#[tokio::test]
async fn a_direct_runtime_success_requires_the_complete_durable_tuple() {
    exercise(Mode::Direct).await;
    exercise(Mode::AbsentRecord).await;
    exercise(Mode::PartialRecord).await;
}
