//! The consulted person's typed answer: what it sends and which receipt it takes.
use super::*;

#[derive(Clone, Copy)]
pub(in crate::canonical) enum Receipt {
    Prepared,
    Audible,
    OtherProfile,
}
pub(super) async fn emit(
    receipt: Receipt,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
    first: &Envelope,
) {
    let payload = &first.original()["payload"];
    assert_eq!(
        payload["private_consultation"],
        json!({"profile":"connect-private-audio-v1","operation_record_id":"asked"})
    );
    assert_eq!(payload["streams_offered"].as_array().unwrap().len(), 1);
    let mut private = json!({"profile":"connect-private-audio-v1",
        "operation_record_id":"asked","prepared_muted":true});
    match receipt {
        Receipt::Prepared => {}
        Receipt::Audible => private["prepared_muted"] = json!(false),
        Receipt::OtherProfile => private["profile"] = json!("another"),
    }
    let value = json!({"operation_id":"native-original","state":"completed","revision":1,
        "result":{"streams":["audio"],"stream_revision":2,"private_consultation":private}});
    let completed = async |writer: &mut quinn::SendStream, request: &Envelope| {
        let update = "operation.updated";
        write(writer, signer, request, update, value.clone(), true).await;
        write(writer, signer, request, "ack", json!({}), true).await;
    };
    completed(writer, first).await;
    let query = read(reader).await;
    assert_eq!(query.kind(), "operation.get");
    completed(writer, &query).await;
}
fn audio() -> OfferedStream {
    let mut audio = offered().first;
    audio.direction = Direction::Sendrecv;
    audio
}
#[tokio::test]
async fn an_answered_consultation_names_its_record_and_reports_the_muted_device() {
    let (client, session, host) = client(Case::Consultation(Receipt::Prepared)).await;
    let operation = session
        .answer_consultation(
            "connection_one".parse().unwrap(),
            "asked".parse().unwrap(),
            audio(),
            mutation(),
        )
        .await
        .unwrap();
    let connection = operation.wait(options()).await.unwrap().value;
    assert_eq!(
        connection.prepared_consultation().unwrap().as_str(),
        "asked"
    );
    assert_eq!(connection.receipt_stream_revision().unwrap().get(), 2);
    close(client, host).await;
}
#[tokio::test]
async fn an_answered_consultation_takes_no_receipt_of_an_audible_or_unknown_leg() {
    for receipt in [Receipt::Audible, Receipt::OtherProfile] {
        let (client, session, host) = client(Case::Consultation(receipt)).await;
        let id = "connection_one".parse().unwrap();
        let operation = session
            .answer_consultation(id, "asked".parse().unwrap(), audio(), mutation())
            .await
            .unwrap();
        let Err(error) = operation.wait(options()).await else {
            panic!("this receipt must not count as a private device")
        };
        assert_eq!(error.kind, sdk::ErrorKind::Protocol);
        close(client, host).await;
    }
}
