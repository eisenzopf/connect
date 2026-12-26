//! ALIGN-013: what a caller learns when its signed authority ends, and when
//! the peer is only lost. The server holds every reply until after that.
use super::*;
use crate::canonical::tests::sdk_native::isolation::WritePause;

#[derive(Clone, Copy, PartialEq)]
pub(in crate::canonical) enum Case {
    /// The signed notice arrives first, then the complete held reply.
    Notice,
    /// The complete reply arrives first, then the signed notice.
    ReplyThenNotice,
    /// The server closes the connection as soon as its transport acknowledges
    /// the notice, before this client can have verified it.
    NoticeThenClose,
    /// The signaling stream ends without any notice.
    Lost,
    /// The connection closes without any notice.
    Closed,
    /// The connection closes when only part of the notice was received.
    HalfNotice,
    /// A complete notice arrives whose signature does not match it.
    BadSignature,
    /// The test holds a second request before its first byte. The connection
    /// then closes, with or without a notice.
    UnsentThenNotice,
    UnsentThenClosed,
    /// The server has read the start of a second request, and leaves no room
    /// for its end, when it sends the notice and closes.
    PartlySent,
}
impl Case {
    pub(in crate::canonical) fn closes(self) -> bool {
        !matches!(
            self,
            Self::Notice | Self::ReplyThenNotice | Self::Lost | Self::BadSignature
        )
    }
    pub(in crate::canonical) fn limit(self, config: &mut quinn::ServerConfig) {
        if self == Self::PartlySent {
            let mut transport = quinn::TransportConfig::default();
            transport.stream_receive_window(4096u32.into());
            config.transport_config(Arc::new(transport));
        }
    }
}

const RESULT: &str = "only-the-retired-credential-may-read-this";

pub(super) async fn emit(
    case: Case,
    request: Envelope,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
    second_held: &Notify,
) {
    match case {
        Case::Lost => {
            writer.finish().unwrap();
            return;
        }
        Case::Closed => return,
        Case::UnsentThenNotice => second_held.notified().await,
        Case::UnsentThenClosed => {
            second_held.notified().await;
            return;
        }
        Case::PartlySent => reader.read_exact(&mut [0; 8]).await.unwrap(),
        _ => (),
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
    let mut framed = Vec::new();
    for (index, frame) in frames.iter_mut().enumerate() {
        if index > 0 {
            frame["cid"] = json!("conv_one");
            frame["in_reply_to"] = json!(request.id());
        }
        let mut signed = signer.sign(frame).unwrap();
        if index == 0 && case == Case::BadSignature {
            signed["payload"]["reason"] = json!("never-signed");
        }
        Envelope::from_value(signed.clone()).unwrap();
        let raw = serde_json::to_vec(&signed).unwrap();
        framed.push([&(raw.len() as u32).to_be_bytes()[..], &raw].concat());
    }
    if case == Case::ReplyThenNotice {
        framed.rotate_left(1);
    }
    let mut bytes = framed.concat();
    if case == Case::HalfNotice {
        let notice = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        bytes.truncate(4 + notice / 2);
    }
    // One write: the reply is already here when the client reads the notice.
    let _ = writer.write_all(&bytes).await;
    if case.closes() {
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
    mutate_with(client, "private fixture".into()).await
}

async fn mutate_with(client: &Client, text: String) -> sdk::Error {
    mutate_as(client, "original-send", text).await
}

async fn mutate_as(client: &Client, operation: &str, text: String) -> sdk::Error {
    let sent = client
        .conversation_by_id("conv_one".parse().unwrap())
        .send(
            "original-message".parse().unwrap(),
            NonEmpty {
                first: "part_one".parse().unwrap(),
                rest: vec![],
            },
            text,
            MutationOptions {
                operation_id: operation.parse().unwrap(),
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

/// The reply was received, but not yet read, when the notice was verified.
#[tokio::test]
async fn a_reply_still_queued_when_the_notice_is_verified_is_never_handed_out() {
    let (mut peer, host, _ready) =
        controlled(Fault::SdkWorker(Traffic::Retired(Case::ReplyThenNotice))).await;
    peer.start_signaling_reader().unwrap();
    peer.keepalive().await.unwrap();
    // The reader closes this connection only after it has verified the notice.
    tokio::time::timeout(Duration::from_secs(3), peer.connection.closed())
        .await
        .unwrap();
    assert!(matches!(
        peer.receive_owned_frame().await,
        Err(ClientError::Authentication)
    ));
    peer.shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), host)
        .await
        .unwrap()
        .unwrap();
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

/// Holds the received notice before its verification, until the connection has
/// closed and the worker had time to act on that close alone.
async fn notice_held_past_the_close(
    connection: quinn::Connection,
    verify: Arc<WritePause>,
    closed: impl FnOnce(),
    answered: &AtomicBool,
) {
    verify.held().await;
    connection.closed().await;
    closed();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !answered.load(Ordering::Acquire),
        "a caller was answered before the received notice was verified"
    );
    verify.let_go();
}

#[tokio::test]
async fn a_close_seen_before_the_received_notice_is_verified_waits_for_its_cause() {
    let (mut peer, host, _ready) =
        controlled(Fault::SdkWorker(Traffic::Retired(Case::NoticeThenClose))).await;
    let connection = peer.connection.clone();
    let verify = Arc::new(WritePause::default());
    verify.arm();
    peer.verify_pause = Some(verify.clone());
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let answered = AtomicBool::new(false);
    let call = async {
        let error = mutate(&client).await;
        answered.store(true, Ordering::Release);
        error
    };
    let (error, ()) = tokio::join!(
        call,
        notice_held_past_the_close(connection, verify, || (), &answered)
    );
    assert_eq!(error.kind, sdk::ErrorKind::Authentication);
    assert_eq!(error.certainty, sdk::Certainty::Uncertain);
    later_calls_are_refused(&client).await;
    finish(client, host).await;
}

/// Here the worker's own write fails first, while the notice is still held.
#[tokio::test]
async fn a_write_that_fails_before_the_received_notice_is_verified_waits_for_its_cause() {
    let (mut peer, host, second_held) =
        controlled(Fault::SdkWorker(Traffic::Retired(Case::UnsentThenNotice))).await;
    let connection = peer.connection.clone();
    let verify = Arc::new(WritePause::default());
    verify.arm();
    peer.verify_pause = Some(verify.clone());
    let write = Arc::new(WritePause::default());
    write.arm();
    peer.write_pause = Some(write.clone());
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let answered = AtomicBool::new(false);
    let first = async {
        let error = read(&client).await;
        answered.store(true, Ordering::Release);
        error
    };
    let second = async {
        let error = mutate(&client).await;
        answered.store(true, Ordering::Release);
        error
    };
    let close = async {
        write.held().await;
        write.arm();
        write.let_go();
        write.held().await;
        second_held.notify_one();
        notice_held_past_the_close(connection, verify, || write.let_go(), &answered).await;
    };
    let (read, mutation, ()) = tokio::join!(biased; first, second, close);
    for error in [&read, &mutation] {
        assert_eq!(error.kind, sdk::ErrorKind::Authentication);
        assert_eq!(error.certainty, sdk::Certainty::Refused);
    }
    assert_eq!(
        mutation.operation.unwrap().operation_id.as_str(),
        "original-send"
    );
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

/// Without a verified notice there is no refusal to report, and the wait for
/// one must end by itself: well inside the two second request deadline.
async fn ends_as_transport_loss(case: Case) {
    let (client, host) = connected(case).await;
    let error = tokio::time::timeout(Duration::from_secs(1), mutate(&client))
        .await
        .expect("the wait for a signed cause ends with its connection");
    assert_eq!(error.kind, sdk::ErrorKind::TransportUncertain);
    assert_eq!(error.certainty, sdk::Certainty::Uncertain);
    assert_eq!(
        error.operation.as_ref().unwrap().operation_id.as_str(),
        "original-send"
    );
    let later = read(&client).await;
    assert_eq!(later.kind, sdk::ErrorKind::TransportUncertain);
    assert_eq!(later.certainty, sdk::Certainty::ReadOnly);
    finish(client, host).await;
}
#[tokio::test]
async fn a_connection_closed_without_a_notice_is_transport_loss() {
    ends_as_transport_loss(Case::Closed).await;
}
#[tokio::test]
async fn a_connection_closed_inside_a_notice_is_transport_loss() {
    ends_as_transport_loss(Case::HalfNotice).await;
}
#[tokio::test]
async fn a_notice_with_a_bad_signature_is_transport_loss() {
    ends_as_transport_loss(Case::BadSignature).await;
}

/// The worker had accepted this request and its peer still looked current, but
/// the connection closed before the first byte. Nothing was sent.
async fn unsent(case: Case) -> (sdk::Error, sdk::Error) {
    let (mut peer, host, second_held) = controlled(Fault::SdkWorker(Traffic::Retired(case))).await;
    let connection = peer.connection.clone();
    let pause = Arc::new(WritePause::default());
    peer.write_pause = Some(pause.clone());
    pause.arm();
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let close = async {
        pause.held().await;
        // Let the read go out, and hold the mutation after it.
        pause.arm();
        pause.let_go();
        pause.held().await;
        second_held.notify_one();
        connection.closed().await;
        pause.let_go();
    };
    let (read, mutation, ()) = tokio::join!(biased; read(&client), mutate(&client), close);
    assert_eq!(
        mutation.operation.as_ref().unwrap().operation_id.as_str(),
        "original-send"
    );
    finish(client, host).await;
    (read, mutation)
}
#[tokio::test]
async fn a_mutation_not_sent_before_the_notice_is_refused_without_doubt() {
    let (read, mutation) = unsent(Case::UnsentThenNotice).await;
    for error in [read, mutation] {
        assert_eq!(error.kind, sdk::ErrorKind::Authentication);
        assert_eq!(error.certainty, sdk::Certainty::Refused);
    }
}
#[tokio::test]
async fn a_mutation_not_sent_before_the_connection_was_lost_is_not_submitted() {
    let (read, mutation) = unsent(Case::UnsentThenClosed).await;
    assert_eq!(read.kind, sdk::ErrorKind::TransportUncertain);
    assert_eq!(read.certainty, sdk::Certainty::ReadOnly);
    assert_eq!(mutation.kind, sdk::ErrorKind::TransportUncertain);
    assert_eq!(mutation.certainty, sdk::Certainty::NotSubmitted);
}
#[tokio::test]
async fn a_mutation_cut_off_inside_its_write_is_uncertain_under_its_original_id() {
    let (client, host) = connected(Case::PartlySent).await;
    let (read, mutation) = tokio::join!(
        biased;
        read(&client),
        mutate_with(&client, "x".repeat(16 * 1024))
    );
    assert_eq!(read.kind, sdk::ErrorKind::Authentication);
    assert_eq!(read.certainty, sdk::Certainty::Refused);
    assert_eq!(mutation.kind, sdk::ErrorKind::Authentication);
    assert_eq!(mutation.certainty, sdk::Certainty::Uncertain);
    assert_eq!(
        mutation.operation.unwrap().operation_id.as_str(),
        "original-send"
    );
    finish(client, host).await;
}
#[tokio::test]
async fn a_write_that_expires_before_its_first_byte_is_not_submitted() {
    let (mut peer, host, _ready) =
        controlled(Fault::SdkWorker(Traffic::Retired(Case::Closed))).await;
    peer.deadline = Duration::from_millis(200);
    let pause = Arc::new(WritePause::default());
    peer.write_pause = Some(pause.clone());
    pause.arm();
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let (error, ()) = tokio::join!(biased; mutate(&client), pause.held());
    assert_eq!(error.kind, sdk::ErrorKind::Deadline);
    assert_eq!(error.certainty, sdk::Certainty::NotSubmitted);
    assert_eq!(
        error.operation.unwrap().operation_id.as_str(),
        "original-send"
    );
    finish(client, host).await;
}

/// The worker is still busy with an earlier write when the connection ends, so
/// this mutation never leaves the queue. It was not sent, and says so.
async fn queued(case: Case) -> sdk::Error {
    let (mut peer, host, second_held) = controlled(Fault::SdkWorker(Traffic::Retired(case))).await;
    let connection = peer.connection.clone();
    let pause = Arc::new(WritePause::default());
    peer.write_pause = Some(pause.clone());
    pause.arm();
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let close = async {
        pause.held().await;
        // Let the read go out, and hold the first mutation after it.
        pause.arm();
        pause.let_go();
        pause.held().await;
        second_held.notify_one();
        connection.closed().await;
        pause.let_go();
    };
    // Polled in this order, all three are queued before the worker runs.
    let (_, _, error, ()) = tokio::join!(
        biased;
        read(&client),
        mutate(&client),
        mutate_as(&client, "queued-send", "never written".into()),
        close
    );
    assert_eq!(
        error.operation.as_ref().unwrap().operation_id.as_str(),
        "queued-send"
    );
    finish(client, host).await;
    error
}
#[tokio::test]
async fn a_mutation_still_queued_when_the_authority_ends_is_refused_without_doubt() {
    let error = queued(Case::UnsentThenNotice).await;
    assert_eq!(error.kind, sdk::ErrorKind::Authentication);
    assert_eq!(error.certainty, sdk::Certainty::Refused);
}
#[tokio::test]
async fn a_mutation_still_queued_when_the_connection_is_lost_is_not_submitted() {
    let error = queued(Case::UnsentThenClosed).await;
    assert_eq!(error.kind, sdk::ErrorKind::TransportUncertain);
    assert_eq!(error.certainty, sdk::Certainty::NotSubmitted);
}
