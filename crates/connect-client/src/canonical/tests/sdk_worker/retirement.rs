//! ALIGN-013: what a caller learns when its signed authority ends, and when
//! the peer is only lost. The server holds every reply until after that.
use super::*;

#[derive(Clone, Copy)]
pub(in crate::canonical) enum Case {
    /// The signed notice arrives first, then the complete held reply.
    Notice,
    /// The server closes the connection as soon as its transport acknowledges
    /// the notice, before this client can have verified it.
    NoticeThenClose,
    /// The signaling stream ends without any notice.
    Lost,
}

const RESULT: &str = "only-the-retired-credential-may-read-this";

pub(super) async fn emit(
    case: Case,
    request: Envelope,
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
) {
    if matches!(case, Case::Lost) {
        writer.finish().unwrap();
        return;
    }
    let mut frames = vec![
        envelope(
            "identity.assurance-changed",
            json!({"previous":"identified","current":"anonymous","reason":"authority-retired"}),
        ),
        envelope(
            "operation.updated",
            json!({"operation_id":"original-send","state":"completed","revision":2,
                "result":{"opaque":RESULT}}),
        ),
        envelope("ack", json!({})),
    ];
    let mut bytes = Vec::new();
    for (index, frame) in frames.iter_mut().enumerate() {
        if index > 0 {
            frame["cid"] = json!("conv_one");
            frame["in_reply_to"] = json!(request.id());
        }
        let signed = signer.sign(frame).unwrap();
        Envelope::from_value(signed.clone()).unwrap();
        let raw = serde_json::to_vec(&signed).unwrap();
        bytes.extend_from_slice(&(raw.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&raw);
    }
    // One write: the reply is already here when the client reads the notice.
    let _ = writer.write_all(&bytes).await;
    if matches!(case, Case::NoticeThenClose) {
        writer.finish().unwrap();
        let _ = writer.stopped().await;
    }
}

async fn connected(case: Case) -> (Client, tokio::task::JoinHandle<()>) {
    let (peer, host, _ready) = controlled(Fault::SdkWorker(Traffic::Retired(case))).await;
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    (client, host)
}

async fn read(client: &Client) -> sdk::Error {
    let original = client
        .restore(reference(), client.operation_kinds().message_send)
        .unwrap();
    match original.status(options()).await {
        Ok(snapshot) => panic!("a retired credential read {snapshot:?}"),
        Err(error) => error,
    }
}

async fn mutate(client: &Client) -> sdk::Error {
    let sent = client
        .conversation_by_id("conv_one".parse().unwrap())
        .send(
            "original-message".parse().unwrap(),
            NonEmpty {
                first: "part_one".parse().unwrap(),
                rest: vec![],
            },
            "private fixture".into(),
            MutationOptions {
                operation_id: "original-send".parse().unwrap(),
                request: options(),
                extensions: None,
            },
        )
        .await;
    match sent {
        Ok(_) => panic!("a retired credential received its original result"),
        Err(error) => error,
    }
}

async fn finish(client: Client, host: tokio::task::JoinHandle<()>) {
    client.close(options()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), host)
        .await
        .unwrap()
        .unwrap();
}

/// Neither was sent: the retired client refuses both without any doubt.
async fn later_calls_are_refused(client: &Client) {
    for error in [read(client).await, mutate(client).await] {
        assert_eq!(error.kind, sdk::ErrorKind::Authentication);
        assert!(
            matches!(error.certainty, sdk::Certainty::Refused),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn a_read_reply_held_until_after_the_notice_never_reaches_the_caller() {
    let (client, host) = connected(Case::Notice).await;
    let error = read(&client).await;
    assert_eq!(error.kind, sdk::ErrorKind::Authentication);
    assert_eq!(error.certainty, sdk::Certainty::Refused);
    assert!(!format!("{error:?}").contains(RESULT));
    later_calls_are_refused(&client).await;
    finish(client, host).await;
}

#[tokio::test]
async fn a_sent_mutation_stays_uncertain_under_its_original_id_after_the_notice() {
    let (client, host) = connected(Case::Notice).await;
    let error = mutate(&client).await;
    assert_eq!(error.kind, sdk::ErrorKind::Authentication);
    assert_eq!(error.certainty, sdk::Certainty::Uncertain);
    let key = error.operation.unwrap();
    assert_eq!(key.operation_id.as_str(), "original-send");
    assert_eq!(key.command, "message.send");
    later_calls_are_refused(&client).await;
    finish(client, host).await;
}

#[tokio::test]
async fn a_close_that_outruns_the_verified_notice_is_still_authority_loss() {
    let (client, host) = connected(Case::NoticeThenClose).await;
    let error = mutate(&client).await;
    assert_eq!(error.kind, sdk::ErrorKind::Authentication);
    assert_eq!(error.certainty, sdk::Certainty::Uncertain);
    assert_eq!(
        error.operation.unwrap().operation_id.as_str(),
        "original-send"
    );
    later_calls_are_refused(&client).await;
    finish(client, host).await;
}

#[tokio::test]
async fn a_peer_lost_without_a_notice_is_never_reported_as_a_refusal() {
    let (client, host) = connected(Case::Lost).await;
    let error = mutate(&client).await;
    assert_eq!(error.kind, sdk::ErrorKind::TransportUncertain);
    assert_eq!(error.certainty, sdk::Certainty::Uncertain);
    assert_eq!(
        error.operation.unwrap().operation_id.as_str(),
        "original-send"
    );
    finish(client, host).await;
}
