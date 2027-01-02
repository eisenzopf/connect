//! Files: upload in chunks, as raw bytes and by link, read, inspect, links,
//! delete.
use super::*;
use base64::engine::general_purpose::STANDARD;
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalHttpClient,
};
use connect_protocol::{
    messages::{AttachmentRef, MessageAudience, MessageDraft},
    Artifact, Operation, Outcome,
};
use std::sync::Mutex;

const FUNCTIONS: [&str; 14] = [
    "Conversation.files.begin",
    "Conversation.files.append",
    "Conversation.files.upload",
    "Conversation.files.finish",
    "Conversation.files.inspect",
    "Conversation.files.read",
    "Conversation.files.download",
    "Conversation.files.issueUploadLink",
    "Conversation.files.appendByLink",
    "Conversation.files.uploadByLink",
    "Conversation.files.issueDownloadLink",
    "Conversation.files.readByLink",
    "Conversation.files.downloadByLink",
    "Conversation.files.delete",
];
const OPERATIONS: [&str; 5] = [
    "artifact_append",
    "artifact_begin",
    "artifact_delete",
    "artifact_finish",
    "artifact_get",
];

/// The fixture's own sign-in of the owner, without any SDK.
fn own(h: &Hosted) -> ApplicationClientConfig {
    ApplicationClientConfig {
        endpoint: h.f.server.http_address.unwrap(),
        credential: h.f.client.credential.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(9),
        timeout_ms: 10_000,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_files_functions_match_http() {
    let mut stage = Stage::start().await;
    for transport in TRANSPORTS {
        let mut page = stage.page("files", transport, &OPERATIONS, json!({}));
        // The page asks once for a message that carries its file to the peer.
        let (line, answer) = stage.line_of(&mut page).await;
        let attach = &line["attach"];
        let cid = attach["conversation_id"].as_str().unwrap();
        let mut draft = MessageDraft::text(MessageAudience::all(), "the note");
        draft.attachments.push(AttachmentRef {
            id: attach["artifact_id"].as_str().unwrap().into(),
            content_type: attach["media_type"].as_str().unwrap().into(),
            size_bytes: attach["size"].as_u64().unwrap(),
        });
        let message = CanonicalHttpClient::open(own(&stage.h))
            .await
            .unwrap()
            .send_message(
                &format!("browser-send-file-{transport}"),
                cid,
                &format!("browser-file-message-{transport}"),
                draft,
            )
            .await
            .unwrap()
            .message_id;
        answer.send(json!({"message": message})).unwrap();
        let result = page.finish().await;
        assert_eq!(result["transport"], transport);
        let proven: Vec<&str> = result["proven"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(proven, FUNCTIONS, "functions proven on {transport}");
    }
    stage.close().await;
}

async fn file(client: &mut ApplicationClient, op: Operation) -> Artifact {
    let Outcome::Artifact(value) = client.execute(op.try_into().unwrap()).await.unwrap() else {
        panic!("not a file answer");
    };
    value
}

/// A file of `bytes` in two pieces, up to its finish. The finish is returned
/// for the caller to send.
async fn filled(client: &mut ApplicationClient, cid: &str, word: &str, bytes: &[u8]) -> Operation {
    let start = file(
        client,
        Operation::ArtifactBegin {
            request_id: format!("begin-{word}"),
            conversation_id: cid.into(),
            name: format!("{word}.bin"),
            media_type: "application/octet-stream".into(),
            size: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            to: MessageAudience::all(),
            expires_at: None,
        },
    )
    .await;
    for (i, piece) in bytes.chunks(bytes.len() / 2).enumerate() {
        let offset = (i * (bytes.len() / 2)) as u64;
        let appended = file(
            client,
            Operation::ArtifactAppend {
                request_id: format!("append-{word}-{i}"),
                conversation_id: cid.into(),
                artifact_id: start.id.clone(),
                offset,
                data: STANDARD.encode(piece),
            },
        )
        .await;
        assert_eq!(appended.received, offset + piece.len() as u64);
    }
    Operation::ArtifactFinish {
        request_id: format!("finish-{word}"),
        conversation_id: cid.into(),
        artifact_id: start.id,
    }
}

/// While the server checks another file of the tenant, a read is refused as
/// "capacity-exceeded". The browser function says so, with the server's
/// public problem, exactly as the HTTP answer does; once the check is over
/// the same call reads the bytes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "Explicit installed Chrome via CONNECT_GATE6_CHROME; the browser package must be built"]
async fn browser_sdk_file_read_is_refused_while_a_file_check_is_held() {
    let mut stage = Stage::start().await;
    for transport in TRANSPORTS {
        let mut page = stage.page("files", transport, &["artifact_get"], json!({"held": true}));
        let (line, answer) = stage.line_of(&mut page).await;
        let cid = line["room"].as_str().unwrap().to_owned();
        let mut client = ApplicationClient::open(own(&stage.h)).await.unwrap();
        let word = format!("a-{transport}");
        let finish = filled(&mut client, &cid, &word, b"The file that is read.").await;
        let a = file(&mut client, finish).await;
        assert_eq!(a.state, "ready");
        let word = format!("b-{transport}");
        let finish = filled(&mut client, &cid, &word, &[0x35; 16_384]).await;
        let Operation::ArtifactFinish { artifact_id, .. } = &finish else {
            unreachable!()
        };
        let watched = artifact_id.clone();
        let (entered, waiting) = oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, held) = std::sync::mpsc::channel::<()>();
        let held = Mutex::new(held);
        stage
            .h
            .f
            .server
            .store
            .set_artifact_verification_hook_for_test(Some(Arc::new(move |id| {
                if id == watched {
                    entered.lock().unwrap().take().unwrap().send(()).unwrap();
                    held.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(30))
                        .expect("the held check is released");
                }
            })))
            .unwrap();
        let checking = tokio::spawn(async move { file(&mut client, finish).await });
        waiting.await.unwrap();
        answer.send(json!({"file": a.id})).unwrap();

        // The page called the function once and says what it got.
        let (line, answer) = stage.line_of(&mut page).await;
        assert_eq!(
            line["refused"],
            json!({
                "sdk": "BrowserSdkError", "kind": "application", "certainty": "read-only",
                "problem": {"code": 429, "category": "capacity", "reason": "capacity_exceeded"},
                "http": "capacity-exceeded",
            }),
            "on {transport}"
        );
        release.send(()).unwrap();
        assert_eq!(checking.await.unwrap().state, "ready");
        stage
            .h
            .f
            .server
            .store
            .set_artifact_verification_hook_for_test(None)
            .unwrap();
        answer.send(json!({})).unwrap();

        let (line, answer) = stage.line_of(&mut page).await;
        assert_eq!(
            line,
            json!({"read": STANDARD.encode(b"The file tha"), "offset": 0}),
            "on {transport}"
        );
        answer.send(json!({})).unwrap();
        let result = page.finish().await;
        assert_eq!(result["transport"], transport);
    }
    stage.close().await;
}
