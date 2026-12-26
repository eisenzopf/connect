//! Invite, be answered, prepare audio: the news of the answer reaches the same
//! physical peer while it waits for the replies to its audio offer.
use super::public_audio_subscription::{read, write};
use super::*;

#[derive(Clone, Copy)]
pub(in crate::canonical) enum Case {
    /// An answered invitation precedes each reply to the offer.
    Answered,
    /// A reply to this very offer names another Connection.
    ForeignConnection,
    /// News keeps arriving, but never a reply.
    NewsOnly,
    /// The login ends while the offer waits.
    Bye,
}

async fn news(
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
    kind: &str,
) -> std::result::Result<(), quinn::WriteError> {
    let frame = sdk_invitations::answer(kind, "invite-request");
    let raw = serde_json::to_vec(&signer.sign(&frame).unwrap()).unwrap();
    writer.write_all(&(raw.len() as u32).to_be_bytes()).await?;
    writer.write_all(&raw).await
}

pub(super) async fn emit(
    case: Case,
    offer: Envelope,
    writer: &mut quinn::SendStream,
    reader: &mut quinn::RecvStream,
    signer: &Sig9421Signer,
) {
    assert_eq!(offer.kind(), "connection.offer");
    assert_eq!(offer.scope(Scope::Operation), Some("original-audio"));
    let codec = json!({"name":"pcmu","params":{"payload_type":0,"sample_rate":8000,"channels":1}});
    let setup = json!({"kind":"native-prepared/1","revision":1,"offer_id":offer.id(),"streams":[{
        "strm_id":"audio","kind":"audio","direction":"sendrecv","stream_local_id":9,"codec":codec}]});
    let capabilities = offer.original()["payload"]["capabilities"].clone();
    let answer = json!({
        "by_participant":"part_one","substrate":"quic","capabilities":capabilities,
        "streams_answered":[{"id":"audio","kind":"audio","direction":"sendrecv","codec":codec}],
        "substrate_setup":setup});
    match case {
        Case::NewsOnly => {
            while news(writer, signer, "session.accept").await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            return;
        }
        Case::Bye => {
            let raw = signer
                .sign(&envelope("auth.bye", json!({"reason":"revoked"})))
                .unwrap();
            let raw = serde_json::to_vec(&raw).unwrap();
            writer
                .write_all(&(raw.len() as u32).to_be_bytes())
                .await
                .unwrap();
            writer.write_all(&raw).await.unwrap();
            return;
        }
        Case::ForeignConnection => {
            let mut other = offer.original().clone();
            other["connid"] = json!("another-connection");
            let other = Envelope::from_value(other).unwrap();
            write(writer, signer, &other, "connection.answer", answer, true).await;
            return;
        }
        Case::Answered => (),
    }
    news(writer, signer, "session.accept").await.unwrap();
    write(writer, signer, &offer, "connection.answer", answer, true)
        .await
        .unwrap();
    news(writer, signer, "session.reject").await.unwrap();
    let request = write(
        writer,
        signer,
        &offer,
        "connection.offer",
        json!({
            "by_participant":"part_one","substrate":"quic","capabilities":capabilities,
            "streams_offered":[{"id":"audio","kind":"audio","direction":"sendrecv","codec_preferences":["pcmu"]}],
            "substrate_setup":setup}),
        false,
    )
    .await
    .unwrap();
    let confirmation = read(reader).await.unwrap();
    assert_eq!(confirmation.kind(), "connection.answer");
    assert_eq!(confirmation.scope(Scope::Reply), Some(request.id()));
    assert_eq!(confirmation.original()["payload"]["substrate_setup"], setup);
    let query = read(reader).await.unwrap();
    assert_eq!(query.kind(), "operation.get");
    news(writer, signer, "session.accept").await.unwrap();
    write(
        writer,
        signer,
        &query,
        "operation.updated",
        json!({"operation_id":"original-audio","record_id":"original-record",
            "command_type":"connection.offer","expected_revision":0,"state":"completed","revision":2,
            "result":{"streams":["audio"],"stream_revision":1}}),
        true,
    )
    .await
    .unwrap();
    write(writer, signer, &query, "ack", json!({}), true)
        .await
        .unwrap();
}

async fn prepare(
    case: Case,
    deadline: Duration,
) -> (Result<PublicNativeAudio>, tokio::task::JoinHandle<()>) {
    let (mut client, host, _) = controlled(Fault::PublicAudioPreparation(case)).await;
    client.deadline = deadline;
    let audio = client
        .prepare_public_native_audio(
            CommandScope {
                conversation_id: Some("conv_one".into()),
                session_id: Some("session_one".into()),
                connection_id: Some("original-connection".into()),
                operation_id: Some("original-audio".into()),
                expected_revision: Some(0),
            },
            json!({"by_participant":"part_one","substrate":"quic",
                "capabilities":{"audio_codecs":[{"name":"g.711-mu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},
                "streams_offered":[{"id":"audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}),
        )
        .await;
    (audio, host)
}
async fn join(host: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(3), host)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn an_answered_invitation_before_each_audio_reply_reaches_the_application() {
    let (audio, host) = prepare(Case::Answered, Duration::from_secs(2)).await;
    let mut audio = audio.unwrap();
    assert_eq!(audio.stream_revision(), 1);
    for kind in ["session.accept", "session.reject", "session.accept"] {
        let frame = audio.receive_signaling().await.unwrap();
        let expected = sdk_invitations::answer(kind, "invite-request");
        for field in [
            "type",
            "cid",
            "sid",
            "operation_id",
            "in_reply_to",
            "payload",
        ] {
            assert_eq!(frame.original()[field], expected[field], "{field}");
        }
    }
    audio.shutdown().await.unwrap();
    join(host).await;
}

#[tokio::test]
async fn a_reply_to_the_audio_offer_for_another_connection_is_still_refused() {
    let (audio, host) = prepare(Case::ForeignConnection, Duration::from_secs(2)).await;
    assert!(matches!(audio.err(), Some(ClientError::Protocol)));
    join(host).await;
}

#[tokio::test]
async fn news_cannot_prolong_the_wait_for_an_audio_reply() {
    let started = tokio::time::Instant::now();
    let (audio, host) = prepare(Case::NewsOnly, Duration::from_millis(200)).await;
    assert!(matches!(audio.err(), Some(ClientError::Timeout)));
    assert!(started.elapsed() < Duration::from_secs(2));
    join(host).await;
}

#[tokio::test]
async fn an_ended_login_ends_the_wait_for_an_audio_reply() {
    let (audio, host) = prepare(Case::Bye, Duration::from_secs(2)).await;
    assert!(matches!(audio.err(), Some(ClientError::Transport)));
    join(host).await;
}
