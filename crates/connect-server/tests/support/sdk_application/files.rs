//! The fourteen file functions of `sdk::Conversation`, each against the real server.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_client::{sdk::BeginFile, LinkPurpose, MessageAudience, MessageDraft};
use sha2::{Digest, Sha256};

fn bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}
pub fn begin(name: &str, data: &[u8]) -> BeginFile {
    BeginFile {
        name: name.into(),
        media_type: "application/octet-stream".into(),
        size: data.len() as u64,
        sha256: hex::encode(Sha256::digest(data)),
        to: MessageAudience::All(connect_client::messages::AllAudience::All),
        expires_at: None,
    }
}
/// Send a message that carries the file, over the client's signed connection.
async fn attach(
    client: &sdk::Client,
    room: &sdk::Conversation,
    file: &connect_client::Artifact,
) -> sdk::MessageId {
    let mut draft = MessageDraft::text_all("the report");
    draft.msg_id = Some("file-message".into());
    draft.attachments.push(connect_client::AttachmentRef {
        id: file.id.clone(),
        content_type: file.media_type.clone(),
        size_bytes: file.size,
    });
    draft.normalize().unwrap();
    let raw = client.raw();
    let envelope = raw
        .validate(serde_json::json!({
            "v": 2, "type": "message.send", "id": "file-message-frame",
            "ts": chrono::Utc::now(), "cid": room.id().as_str(),
            "operation_id": "file-message-send", "payload": draft,
        }))
        .unwrap();
    raw.request(envelope, wait()).await.unwrap();
    "file-message".parse().unwrap()
}

pub async fn run(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let agent = f.client("agent").await;
    let operator = f.client("operator").await;
    let room = f.room(&reviews, "files-room").await;
    let shared = agent.conversation_by_id(room.id().clone());
    let outside = operator.conversation_by_id(room.id().clone());
    let data = bytes(50_000, 7);

    // file.begin
    let file = room
        .begin_file(begin("report.bin", &data), change("file-begin"))
        .await
        .unwrap();
    assert_eq!(
        (
            file.conversation_id.as_str(),
            file.name.as_str(),
            file.size,
            file.received
        ),
        (room.id().as_str(), "report.bin", 50_000, 0)
    );
    assert_eq!(file.sha256, hex::encode(Sha256::digest(&data)));
    assert_eq!(file.owner_id, f.identity("reviews").as_str());
    assert_eq!(
        room.begin_file(begin("report.bin", &data), change("file-begin"))
            .await
            .unwrap(),
        file,
        "an exact repeat answers the same file"
    );
    refused(
        room.begin_file(begin("other.bin", &data), change("file-begin"))
            .await,
        CONFLICT,
    );
    refused(
        outside
            .begin_file(begin("report.bin", &data), change("outside-begin"))
            .await,
        FORBIDDEN,
    );
    let mut wrong = begin("report.bin", &data);
    wrong.sha256 = "not-a-digest".into();
    refused(room.begin_file(wrong, change("wrong-begin")).await, INVALID);
    let id = file.id.as_str();

    // file.append: base64 inside the operation, at most 32 KiB
    let appended = room
        .append_file(id, 0, &data[..10_000], change("file-append"))
        .await
        .unwrap();
    assert_eq!((appended.id.as_str(), appended.received), (id, 10_000));
    assert_eq!(
        room.append_file(id, 0, &data[..10_000], change("file-append"))
            .await
            .unwrap(),
        appended
    );
    refused(
        room.append_file(id, 0, &data[1..10_001], change("file-append"))
            .await,
        CONFLICT,
    );
    refused(
        outside
            .append_file(id, 10_000, &data[10_000..10_010], change("outside-append"))
            .await,
        FORBIDDEN,
    );
    // An offset that is not the file's end is a conflict to the server.
    refused(
        room.append_file(id, 9, &data[..10], change("wrong-append"))
            .await,
        CONFLICT,
    );
    // One byte over the server's chunk limit is wrong input to the server.
    refused(
        room.append_file(id, 10_000, &data[..32_769], change("long-append"))
            .await,
        INVALID,
    );
    // Larger than the listener's request limit (64 KiB on this server), the
    // request is cut off before any handler: nothing is stored.
    refused(
        room.append_file(id, 10_000, &[0; 60_000], change("huge-append"))
            .await,
        TOO_LARGE,
    );
    assert_eq!(
        room.inspect_file(id, wait()).await.unwrap().received,
        10_000
    );

    // file.upload: raw bytes on the byte route
    let uploaded = room
        .upload_file(
            id,
            10_000,
            data[10_000..30_000].to_vec(),
            change("file-upload"),
        )
        .await
        .unwrap();
    assert_eq!((uploaded.id.as_str(), uploaded.received), (id, 30_000));
    assert_eq!(
        room.upload_file(
            id,
            10_000,
            data[10_000..30_000].to_vec(),
            change("file-upload")
        )
        .await
        .unwrap(),
        uploaded
    );
    refused(
        room.upload_file(id, 10_000, data[..20_000].to_vec(), change("file-upload"))
            .await,
        CONFLICT,
    );
    refused(
        outside
            .upload_file(
                id,
                30_000,
                data[30_000..30_010].to_vec(),
                change("outside-upload"),
            )
            .await,
        FORBIDDEN,
    );
    refused(
        room.upload_file(id, 29, data[..10].to_vec(), change("wrong-upload"))
            .await,
        CONFLICT,
    );
    // One byte over the server's chunk limit is wrong input to the server.
    refused(
        room.upload_file(id, 30_000, vec![0; 32 * 1024 + 1], change("long-upload"))
            .await,
        INVALID,
    );
    // Over the listener's body limit the answer has no problem object:
    // it is the public `payload-too-large`, and nothing was stored.
    refused(
        room.upload_file(id, 30_000, vec![0; 70_000], change("huge-upload"))
            .await,
        TOO_LARGE,
    );
    assert_eq!(
        room.inspect_file(id, wait()).await.unwrap().received,
        30_000
    );
    unsent(
        room.upload_file("..", 30_000, data[..10].to_vec(), change("dots-upload"))
            .await,
        ErrorKind::Validation,
        true,
    );

    // file.upload-link.issue
    let upload = room.issue_file_upload_link(id, 300, wait()).await.unwrap();
    assert_eq!(
        (
            upload.conversation_id.as_str(),
            upload.artifact_id.as_str(),
            upload.purpose
        ),
        (room.id().as_str(), id, LinkPurpose::Upload)
    );
    assert!(upload.path.starts_with(&format!(
        "/v1/conversations/{}/artifacts/{id}/links/",
        room.id().as_str()
    )));
    // The link's token is the server's own: far longer than an id.
    assert!(
        upload.path.len() > 512 && upload.path.len() <= 8192,
        "{}",
        upload.path.len()
    );
    refused(
        outside.issue_file_upload_link(id, 300, wait()).await,
        FORBIDDEN_READ,
    );
    refused(
        room.issue_file_upload_link(id, 0, wait()).await,
        INVALID_READ,
    );

    // file.link.append
    let by_link = room
        .append_file_by_link(
            id,
            &upload.path,
            30_000,
            &data[30_000..40_000],
            change("link-append"),
        )
        .await
        .unwrap();
    assert_eq!((by_link.id.as_str(), by_link.received), (id, 40_000));
    assert_eq!(
        room.append_file_by_link(
            id,
            &upload.path,
            30_000,
            &data[30_000..40_000],
            change("link-append")
        )
        .await
        .unwrap(),
        by_link
    );
    refused(
        room.append_file_by_link(
            id,
            &upload.path,
            30_000,
            &data[..10_000],
            change("link-append"),
        )
        .await,
        CONFLICT,
    );
    refused(
        outside
            .append_file_by_link(
                id,
                &upload.path,
                40_000,
                &data[40_000..40_010],
                change("outside-link-append"),
            )
            .await,
        FORBIDDEN,
    );
    let forged = format!("{}x", upload.path);
    refused(
        room.append_file_by_link(
            id,
            &forged,
            40_000,
            &data[40_000..40_010],
            change("wrong-link-append"),
        )
        .await,
        FORBIDDEN,
    );

    // file.link.upload
    let finished_upload = room
        .upload_file_by_link(
            &upload,
            40_000,
            data[40_000..].to_vec(),
            change("link-upload"),
        )
        .await
        .unwrap();
    assert_eq!(
        (finished_upload.id.as_str(), finished_upload.received),
        (id, 50_000)
    );
    assert_eq!(
        room.upload_file_by_link(
            &upload,
            40_000,
            data[40_000..].to_vec(),
            change("link-upload")
        )
        .await
        .unwrap(),
        finished_upload
    );
    refused(
        room.upload_file_by_link(
            &upload,
            40_000,
            data[..10_000].to_vec(),
            change("link-upload"),
        )
        .await,
        CONFLICT,
    );
    refused(
        outside
            .upload_file_by_link(
                &upload,
                40_000,
                data[40_000..].to_vec(),
                change("outside-link-upload"),
            )
            .await,
        FORBIDDEN,
    );
    let mut forged_link = upload.clone();
    forged_link.path = forged.clone();
    refused(
        room.upload_file_by_link(
            &forged_link,
            40_000,
            data[40_000..].to_vec(),
            change("wrong-link-upload"),
        )
        .await,
        FORBIDDEN,
    );
    // A link of another file never forms a request for this Conversation.
    let mut foreign = upload.clone();
    foreign.conversation_id = "conv_elsewhere".into();
    unsent(
        room.upload_file_by_link(
            &foreign,
            40_000,
            data[40_000..].to_vec(),
            change("foreign-link-upload"),
        )
        .await,
        ErrorKind::Validation,
        true,
    );

    // file.inspect
    let seen = room.inspect_file(id, wait()).await.unwrap();
    assert_eq!(
        (seen.id.as_str(), seen.received, seen.size),
        (id, 50_000, 50_000)
    );
    refused(outside.inspect_file(id, wait()).await, FORBIDDEN_READ);
    refused(
        room.inspect_file("art_nobody_has", wait()).await,
        FORBIDDEN_READ,
    );

    // file.finish
    refused(
        outside.finish_file(id, change("outside-finish")).await,
        FORBIDDEN,
    );
    refused(
        room.finish_file("art_nobody_has", change("wrong-finish"))
            .await,
        FORBIDDEN,
    );
    let ready = room.finish_file(id, change("file-finish")).await.unwrap();
    assert_eq!((ready.id.as_str(), ready.state.as_str()), (id, "ready"));
    assert_eq!(
        room.finish_file(id, change("file-finish")).await.unwrap(),
        ready
    );
    refused(
        room.finish_file(&format!("{id}x"), change("file-finish"))
            .await,
        CONFLICT,
    );

    // file.read
    let chunk = room.read_file(id, 0, 16_384, wait()).await.unwrap();
    assert_eq!(
        (chunk.artifact.id.as_str(), chunk.offset, chunk.eof),
        (id, 0, false)
    );
    assert_eq!(STANDARD.decode(&chunk.data).unwrap(), &data[..16_384]);
    refused(outside.read_file(id, 0, 16, wait()).await, FORBIDDEN_READ);
    refused(room.read_file(id, 0, 0, wait()).await, INVALID_READ);

    // file.download
    let tail = ok(room.download_file(id, 20_000, 32 * 1024, wait()).await);
    assert_eq!((tail.offset, tail.eof), (20_000, true));
    assert_eq!(tail.data, &data[20_000..]);
    // Over this server's chunk limit.
    refused(
        room.download_file(id, 0, 32 * 1024 + 1, wait()).await,
        INVALID_READ,
    );
    refused(
        outside.download_file(id, 0, 16, wait()).await,
        FORBIDDEN_READ,
    );
    // Past the end of the file the server shows nothing, as for a file nobody has.
    refused(
        room.download_file(id, 50_001, 16, wait()).await,
        FORBIDDEN_READ,
    );
    unsent(
        room.download_file(".", 0, 16, wait()).await,
        ErrorKind::Validation,
        false,
    );
    unsent(
        room.download_file(id, 0, 0, wait()).await,
        ErrorKind::Validation,
        false,
    );

    // file.download-link.issue: for a recipient of a message that carries the file
    let message = attach(&reviews, &room, &ready).await;
    let download = shared
        .issue_file_download_link(id, message.clone(), 60, wait())
        .await
        .unwrap();
    assert_eq!(
        (
            download.artifact_id.as_str(),
            download.purpose,
            download.message_id.as_deref()
        ),
        (id, LinkPurpose::Download, Some(message.as_str()))
    );
    refused(
        outside
            .issue_file_download_link(id, message.clone(), 60, wait())
            .await,
        FORBIDDEN_READ,
    );
    refused(
        shared
            .issue_file_download_link(id, "msg_nobody_sent".parse().unwrap(), 60, wait())
            .await,
        FORBIDDEN_READ,
    );

    // file.link.read
    let linked = shared
        .read_file_by_link(id, &download.path, 100, 200, wait())
        .await
        .unwrap();
    assert_eq!((linked.offset, linked.eof), (100, false));
    assert_eq!(STANDARD.decode(&linked.data).unwrap(), &data[100..300]);
    refused(
        outside
            .read_file_by_link(id, &download.path, 0, 16, wait())
            .await,
        FORBIDDEN_READ,
    );
    refused(
        shared
            .read_file_by_link(id, &format!("{}x", download.path), 0, 16, wait())
            .await,
        FORBIDDEN_READ,
    );

    // file.link.download
    let linked = shared
        .download_file_by_link(&download, 49_000, 2_000, wait())
        .await
        .unwrap();
    assert_eq!((linked.offset, linked.eof), (49_000, true));
    assert_eq!(linked.data, &data[49_000..]);
    refused(
        outside
            .download_file_by_link(&download, 0, 16, wait())
            .await,
        FORBIDDEN_READ,
    );
    let mut forged_link = download.clone();
    forged_link.path.push('x');
    refused(
        shared
            .download_file_by_link(&forged_link, 0, 16, wait())
            .await,
        FORBIDDEN_READ,
    );
    let mut foreign = download.clone();
    foreign.artifact_id = "art_elsewhere".into();
    unsent(
        shared.download_file_by_link(&foreign, 0, 16, wait()).await,
        ErrorKind::Validation,
        false,
    );

    // file.delete
    refused(
        outside.delete_file(id, change("outside-delete")).await,
        FORBIDDEN,
    );
    refused(
        room.delete_file("art_nobody_has", change("wrong-delete"))
            .await,
        FORBIDDEN,
    );
    let deleted = room.delete_file(id, change("file-delete")).await.unwrap();
    assert_eq!(
        (deleted.id.as_str(), deleted.state.as_str()),
        (id, "deleted")
    );
    assert_eq!(
        room.delete_file(id, change("file-delete")).await.unwrap(),
        deleted
    );
    refused(
        room.delete_file(&format!("{id}x"), change("file-delete"))
            .await,
        // The file is looked up first: another file under the same id is a file nobody has.
        FORBIDDEN,
    );
    assert_eq!(
        room.inspect_file(id, wait()).await.unwrap().state,
        "deleted"
    );

    // Without an application part nothing is sent, as for `receipts`.
    let bare = f.client_without_application("reviews").await;
    let bare_room = bare.conversation_by_id(room.id().clone());
    unsent(
        bare_room.inspect_file(id, wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare_room
            .begin_file(begin("bare.bin", &data), change("bare-begin"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    unsent(
        bare_room.download_file(id, 0, 16, wait()).await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare_room
            .upload_file(id, 0, data[..16].to_vec(), change("bare-upload"))
            .await,
        ErrorKind::Unsupported,
        true,
    );
    // Extensions do not exist on these operations.
    let mut extended = change("extended-begin");
    extended.extensions = Some([("x".to_string(), serde_json::json!(1))].into());
    unsent(
        room.begin_file(begin("extended.bin", &data), extended)
            .await,
        ErrorKind::Validation,
        true,
    );
    for client in [bare, operator, agent, reviews] {
        client.close(wait()).await.unwrap();
    }
}

const MIB: usize = 1024 * 1024;

/// The size rule on a server with the default chunk of 32 KiB. The SDK has no
/// chunk limit of its own below the server's hard maximum of 1 MiB: up to
/// there the request is sent and the server's refusal is what the caller
/// sees. After every refusal the file holds what it held before.
pub async fn sizes(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let room = f.room(&reviews, "sizes-room").await;
    let data = bytes(200_000, 3);
    let file = room
        .begin_file(begin("sizes.bin", &data), change("sizes-begin"))
        .await
        .unwrap();
    let id = file.id.as_str();
    let link = room.issue_file_upload_link(id, 300, wait()).await.unwrap();
    let held = 32 * 1024;
    let first = room
        .append_file(id, 0, &data[..held], change("sizes-full-chunk"))
        .await
        .unwrap();
    assert_eq!(first.received, held as u64);
    let offset = held as u64;
    let zeros = |len: usize| vec![0_u8; len];

    // One byte over the server's chunk: the server's own refusal, four ways.
    refused(
        room.append_file(id, offset, &zeros(held + 1), change("sizes-a1"))
            .await,
        INVALID,
    );
    refused(
        room.append_file_by_link(id, &link.path, offset, &zeros(held + 1), change("sizes-l1"))
            .await,
        INVALID,
    );
    refused(
        room.upload_file(id, offset, zeros(held + 1), change("sizes-u1"))
            .await,
        INVALID,
    );
    refused(
        room.upload_file_by_link(&link, offset, zeros(held + 1), change("sizes-m1"))
            .await,
        INVALID,
    );
    // Over the listener's request limit, and up to the largest chunk any
    // server may be set to: sent, and cut off by the listener.
    for (n, len) in [60_000, MIB].into_iter().enumerate() {
        refused(
            room.append_file(id, offset, &zeros(len), change(&format!("sizes-a2-{n}")))
                .await,
            TOO_LARGE,
        );
        refused(
            room.append_file_by_link(
                id,
                &link.path,
                offset,
                &zeros(len),
                change(&format!("sizes-l2-{n}")),
            )
            .await,
            TOO_LARGE,
        );
    }
    for (n, len) in [70_000, MIB].into_iter().enumerate() {
        refused(
            room.upload_file(id, offset, zeros(len), change(&format!("sizes-u2-{n}")))
                .await,
            TOO_LARGE,
        );
        refused(
            room.upload_file_by_link(&link, offset, zeros(len), change(&format!("sizes-m2-{n}")))
                .await,
            TOO_LARGE,
        );
    }
    // More than 1 MiB is accepted by no server and is not sent.
    unsent(
        room.append_file(id, offset, &zeros(MIB + 1), change("sizes-a3"))
            .await,
        ErrorKind::Validation,
        true,
    );
    unsent(
        room.append_file_by_link(id, &link.path, offset, &zeros(MIB + 1), change("sizes-l3"))
            .await,
        ErrorKind::Validation,
        true,
    );
    unsent(
        room.upload_file(id, offset, zeros(MIB + 1), change("sizes-u3"))
            .await,
        ErrorKind::Validation,
        true,
    );
    unsent(
        room.upload_file_by_link(&link, offset, zeros(MIB + 1), change("sizes-m3"))
            .await,
        ErrorKind::Validation,
        true,
    );
    // Any other operation keeps the request limit of 64 KiB.
    let mut long = begin("long.bin", &data);
    long.name = "n".repeat(70 * 1024);
    refused(
        room.begin_file(long, change("sizes-long-name")).await,
        INVALID,
    );
    // Nothing of all this was stored.
    assert_eq!(
        room.inspect_file(id, wait()).await.unwrap().received,
        offset
    );
}

/// A server whose operator set the chunk to 256 KiB takes 100 KiB at a time,
/// through the operation and through the byte route, with and without a link.
pub async fn large_chunks(f: &Fixture) {
    let reviews = f.client("reviews").await;
    let room = f.room(&reviews, "large-room").await;
    let piece = 100 * 1024;
    let data = bytes(4 * piece, 5);
    let file = room
        .begin_file(begin("large.bin", &data), change("large-begin"))
        .await
        .unwrap();
    let id = file.id.as_str();
    let link = room.issue_file_upload_link(id, 300, wait()).await.unwrap();
    let part = |n: usize| &data[n * piece..(n + 1) * piece];
    let at = |n: usize| (n * piece) as u64;
    let a = room
        .append_file(id, at(0), part(0), change("large-a"))
        .await
        .unwrap();
    assert_eq!(a.received, at(1));
    let u = room
        .upload_file(id, at(1), part(1).to_vec(), change("large-u"))
        .await
        .unwrap();
    assert_eq!(u.received, at(2));
    let l = room
        .append_file_by_link(id, &link.path, at(2), part(2), change("large-l"))
        .await
        .unwrap();
    assert_eq!(l.received, at(3));
    let m = room
        .upload_file_by_link(&link, at(3), part(3).to_vec(), change("large-m"))
        .await
        .unwrap();
    assert_eq!(m.received, at(4));
    let finished = room.finish_file(id, change("large-finish")).await.unwrap();
    assert_eq!(finished.received, data.len() as u64);
}
