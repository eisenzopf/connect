//! Files: upload in chunks and by link, read, inspect, links, delete.
use super::*;
use base64::engine::general_purpose::STANDARD;
use connect_protocol::messages::{AttachmentRef, MessageAudience, MessageDraft};
use sha2::{Digest, Sha256};

const GROUP: &[&str] = &[
    "Conversation.files.download",
    "Conversation.files.upload",
    "Conversation.files.download_by_link",
    "Conversation.files.upload_by_link",
    "Conversation.files.begin",
    "Conversation.files.append",
    "Conversation.files.finish",
    "Conversation.files.read",
    "Conversation.files.inspect",
    "Conversation.files.issue_upload_link",
    "Conversation.files.issue_download_link",
    "Conversation.files.read_by_link",
    "Conversation.files.append_by_link",
    "Conversation.files.delete",
];
const BODY: &[u8] = b"first half, second half.";

fn begin(cid: &str, id: &str, size: usize) -> (Value, Value) {
    let sha256 = hex::encode(Sha256::digest(BODY));
    (
        json!({"conversation_id":cid,"operation_id":id,"input":{"name":"note.bin",
            "media_type":"application/octet-stream","size":size,"sha256":sha256,"to":"all"}}),
        json!({"op":"artifact_begin","to":"all","request_id":id,"conversation_id":cid,
            "name":"note.bin","media_type":"application/octet-stream","size":size,"sha256":sha256}),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_files_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-files-room", &["peer"]).await;
    let inspect = |file: &str| json!({"op":"artifact_inspect","conversation_id":cid,"artifact_id":file});

    // begin
    let (arguments, _) = begin(&cid, "py-begin", BODY.len());
    let begun = s
        .call("member", "Conversation.files.begin", arguments.clone())
        .await
        .unwrap();
    let file = begun["id"].as_str().unwrap().to_owned();
    assert_eq!(
        (begun["conversation_id"].as_str(), begun["received"].as_u64(), begun["size"].as_u64()),
        (Some(cid.as_str()), Some(0), Some(BODY.len() as u64))
    );
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"], begun);
    // The same call under the same id gives the same file, not a second one.
    assert_eq!(
        s.call("member", "Conversation.files.begin", arguments).await.unwrap()["id"],
        file.as_str()
    );
    // Another body under the same id is refused as the server refuses it.
    let (changed, _) = begin(&cid, "py-begin", BODY.len() + 1);
    let (_, fresh) = begin(&cid, "py-begin", BODY.len() + 1);
    s.refused_as_http("member", "Conversation.files.begin", changed, fresh, "conflict")
        .await;
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = begin(&cid, &format!("py-begin-{who}"), BODY.len());
        let refusal = s
            .refused_as_http(who, "Conversation.files.begin", arguments, operation, "forbidden")
            .await;
        assert_eq!(refusal.kind, "authentication");
    }
    let (mut wrong, _) = begin(&cid, "py-begin-wrong", BODY.len());
    wrong["input"]["size"] = json!(-1);
    s.not_sent("Conversation.files.begin", wrong).await;
    let (mut wrong, _) = begin(&cid, "py-begin-extension", BODY.len());
    wrong["extensions"] = json!({"note":"none travel"});
    s.not_sent("Conversation.files.begin", wrong).await;

    // append: the first half as a chunk of the operation
    let half = BODY.len() / 2;
    let chunk = |id: &str, offset: usize, bytes: &[u8]| {
        (
            json!({"conversation_id":cid,"operation_id":id,"file_id":file,"offset":offset,"data":STANDARD.encode(bytes)}),
            json!({"op":"artifact_append","request_id":id,"conversation_id":cid,"artifact_id":file,"offset":offset,"data":STANDARD.encode(bytes)}),
        )
    };
    let (arguments, _) = chunk("py-append", 0, &BODY[..half]);
    let appended = s
        .call("member", "Conversation.files.append", arguments.clone())
        .await
        .unwrap();
    assert_eq!(appended["received"], half);
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"], appended);
    assert_eq!(
        s.call("member", "Conversation.files.append", arguments).await.unwrap()["received"],
        half,
        "an exact repeat adds nothing"
    );
    let (changed, operation) = chunk("py-append", 0, &BODY[half..]);
    s.refused_as_http("member", "Conversation.files.append", changed, operation, "conflict")
        .await;
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = chunk(&format!("py-append-{who}"), half, &BODY[half..]);
        s.refused_as_http(who, "Conversation.files.append", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, operation) = chunk("py-append-gap", half + 1, b"x");
    s.refused_as_http("member", "Conversation.files.append", arguments, operation, "conflict")
        .await;
    let (mut wrong, _) = chunk("py-append-wrong", half, b"x");
    wrong["data"] = json!(7);
    s.not_sent("Conversation.files.append", wrong).await;

    // issue_upload_link and append_by_link: the second half through a link
    let link = s
        .call(
            "member",
            "Conversation.files.issue_upload_link",
            json!({"conversation_id":cid,"file_id":file,"expires_in":60}),
        )
        .await
        .unwrap();
    assert_eq!(
        (link["purpose"].as_str(), link["artifact_id"].as_str(), link["conversation_id"].as_str()),
        (Some("upload"), Some(file.as_str()), Some(cid.as_str()))
    );
    let path = link["path"].as_str().unwrap().to_owned();
    for who in ["narrow", "outsider"] {
        s.refused_as_http(
            who,
            "Conversation.files.issue_upload_link",
            json!({"conversation_id":cid,"file_id":file,"expires_in":60}),
            json!({"op":"artifact_upload_link","conversation_id":cid,"artifact_id":file,"expires_in":60}),
            "forbidden",
        )
        .await;
    }
    s.refused_as_http(
        "member",
        "Conversation.files.issue_upload_link",
        json!({"conversation_id":cid,"file_id":file,"expires_in":0}),
        json!({"op":"artifact_upload_link","conversation_id":cid,"artifact_id":file,"expires_in":0}),
        "invalid-request",
    )
    .await;
    s.not_sent(
        "Conversation.files.issue_upload_link",
        json!({"conversation_id":cid,"file_id":"","expires_in":60}))
    .await;
    let by_link = |id: &str, link: &str, bytes: &[u8]| {
        (
            json!({"conversation_id":cid,"operation_id":id,"file_id":file,"link":link,"offset":half,"data":STANDARD.encode(bytes)}),
            json!({"op":"artifact_link_append","request_id":id,"conversation_id":cid,"artifact_id":file,"link":link,"offset":half,"data":STANDARD.encode(bytes)}),
        )
    };
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = by_link(&format!("py-link-append-{who}"), &path, &BODY[half..]);
        let refusal = s
            .refused_as_http(who, "Conversation.files.append_by_link", arguments, operation, "forbidden")
            .await;
        let secret = path.rsplit('/').next().unwrap();
        assert!(!refusal.text.contains(secret), "a link never enters an error text");
    }
    let (arguments, _) = by_link("py-link-append", &path, &BODY[half..]);
    let complete = s
        .call("member", "Conversation.files.append_by_link", arguments.clone())
        .await
        .unwrap();
    assert_eq!(complete["received"], BODY.len());
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"], complete);
    assert_eq!(
        s.call("member", "Conversation.files.append_by_link", arguments).await.unwrap()["received"],
        BODY.len()
    );
    let (changed, operation) = by_link("py-link-append", &path, b"other bytes.");
    s.refused_as_http("member", "Conversation.files.append_by_link", changed, operation, "conflict")
        .await;
    let (mut wrong, _) = by_link("py-link-append-wrong", &path, b"x");
    wrong["link"] = json!("");
    s.not_sent("Conversation.files.append_by_link", wrong).await;

    // inspect
    let arguments = json!({"conversation_id":cid,"file_id":file});
    s.reads_as_http("member", "Conversation.files.inspect", arguments.clone(), inspect(&file), "artifact")
        .await;
    for who in ["narrow", "outsider"] {
        s.refused_as_http(who, "Conversation.files.inspect", arguments.clone(), inspect(&file), "forbidden")
            .await;
    }
    s.refused_as_http(
        "member",
        "Conversation.files.inspect",
        json!({"conversation_id":cid,"file_id":"art_none"}),
        inspect("art_none"),
        "forbidden",
    )
    .await;
    s.not_sent("Conversation.files.inspect", json!({"conversation_id":cid,"file_id":5}))
        .await;

    // finish
    let finish = |id: &str| {
        (
            json!({"conversation_id":cid,"operation_id":id,"file_id":file}),
            json!({"op":"artifact_finish","request_id":id,"conversation_id":cid,"artifact_id":file}),
        )
    };
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = finish(&format!("py-finish-{who}"));
        s.refused_as_http(who, "Conversation.files.finish", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, _) = finish("py-finish");
    let finished = s
        .call("member", "Conversation.files.finish", arguments.clone())
        .await
        .unwrap();
    assert_eq!(finished["state"], "ready");
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"], finished);
    assert_eq!(
        s.call("member", "Conversation.files.finish", arguments).await.unwrap(),
        finished
    );
    s.refused_as_http(
        "member",
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-finish","file_id":"art_none"}),
        json!({"op":"artifact_finish","request_id":"py-finish","conversation_id":cid,"artifact_id":"art_none"}),
        "conflict",
    )
    .await;
    s.not_sent(
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-finish-wrong","file_id":""}))
    .await;

    // read
    let read = |offset: u64, limit: u64| {
        (
            json!({"conversation_id":cid,"file_id":file,"offset":offset,"limit":limit}),
            json!({"op":"artifact_get","conversation_id":cid,"artifact_id":file,"offset":offset,"limit":limit}),
        )
    };
    let (arguments, operation) = read(6, 4);
    let part = s
        .reads_as_http("member", "Conversation.files.read", arguments, operation, "artifact_chunk")
        .await;
    assert_eq!(
        (part["data"].as_str(), part["offset"].as_u64(), part["eof"].as_bool()),
        (Some(STANDARD.encode(&BODY[6..10]).as_str()), Some(6), Some(false))
    );
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = read(0, 4);
        s.refused_as_http(who, "Conversation.files.read", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, operation) = read(BODY.len() as u64 + 1, 4);
    s.refused_as_http("member", "Conversation.files.read", arguments, operation, "forbidden")
        .await;
    let (mut wrong, _) = read(0, 4);
    wrong["limit"] = json!(0);
    s.not_sent("Conversation.files.read", wrong).await;

    // A message carries the file to the peer; the peer asks for a link.
    let mut draft = MessageDraft::text(MessageAudience::all(), "the note");
    draft.attachments.push(AttachmentRef {
        id: file.clone(),
        content_type: "application/octet-stream".into(),
        size_bytes: BODY.len() as u64,
    });
    let message = s
        .control("member")
        .await
        .send_message("py-send-file", &cid, "py-file-message", draft)
        .await
        .unwrap()
        .message_id;
    let download = |message: &str| {
        (
            json!({"conversation_id":cid,"file_id":file,"message_id":message,"expires_in":60}),
            json!({"op":"artifact_download_link","conversation_id":cid,"artifact_id":file,"message_id":message,"expires_in":60}),
        )
    };
    let (arguments, _) = download(&message);
    let link = s
        .call("peer", "Conversation.files.issue_download_link", arguments)
        .await
        .unwrap();
    assert_eq!(
        (link["purpose"].as_str(), link["message_id"].as_str()),
        (Some("download"), Some(message.as_str()))
    );
    let path = link["path"].as_str().unwrap().to_owned();
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = download(&message);
        s.refused_as_http(who, "Conversation.files.issue_download_link", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, operation) = download("msg_none");
    s.refused_as_http("peer", "Conversation.files.issue_download_link", arguments, operation, "forbidden")
        .await;
    let (mut wrong, _) = download(&message);
    wrong["expires_in"] = json!("soon");
    s.not_sent("Conversation.files.issue_download_link", wrong).await;

    // read_by_link
    let linked = |link: &str| {
        (
            json!({"conversation_id":cid,"file_id":file,"link":link,"offset":0,"limit":32768}),
            json!({"op":"artifact_link_get","conversation_id":cid,"artifact_id":file,"link":link,"offset":0,"limit":32768}),
        )
    };
    let (arguments, operation) = linked(&path);
    let whole = s
        .reads_as_http("peer", "Conversation.files.read_by_link", arguments, operation, "artifact_chunk")
        .await;
    assert_eq!(
        (whole["data"].as_str(), whole["eof"].as_bool()),
        (Some(STANDARD.encode(BODY).as_str()), Some(true))
    );
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = linked(&path);
        let refusal = s
            .refused_as_http(who, "Conversation.files.read_by_link", arguments, operation, "forbidden")
            .await;
        assert!(!refusal.text.contains(path.rsplit('/').next().unwrap()));
    }
    let (mut wrong, _) = linked(&path);
    wrong["offset"] = json!(-1);
    s.not_sent("Conversation.files.read_by_link", wrong).await;

    // delete
    let delete = |id: &str| {
        (
            json!({"conversation_id":cid,"operation_id":id,"file_id":file}),
            json!({"op":"artifact_delete","request_id":id,"conversation_id":cid,"artifact_id":file}),
        )
    };
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = delete(&format!("py-delete-{who}"));
        s.refused_as_http(who, "Conversation.files.delete", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, _) = delete("py-delete");
    let deleted = s
        .call("member", "Conversation.files.delete", arguments.clone())
        .await
        .unwrap();
    assert_eq!(deleted["state"], "deleted");
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"], deleted);
    assert_eq!(
        s.call("member", "Conversation.files.delete", arguments).await.unwrap(),
        deleted
    );
    s.refused_as_http(
        "member",
        "Conversation.files.delete",
        json!({"conversation_id":cid,"operation_id":"py-delete","file_id":"art_none"}),
        json!({"op":"artifact_delete","request_id":"py-delete","conversation_id":cid,"artifact_id":"art_none"}),
        "forbidden",
    )
    .await;
    s.not_sent(
        "Conversation.files.delete",
        json!({"conversation_id":cid,"operation_id":"py-delete-wrong","file_id":null}))
    .await;
    raw_bytes(&mut s, &cid).await;
    s.finish(GROUP).await;
}

/// The byte routes: the same file again, as raw chunks, and one whole MiB.
async fn raw_bytes(s: &mut Stage, cid: &str) {
    let inspect = |file: &str| json!({"op":"artifact_inspect","conversation_id":cid,"artifact_id":file});
    let (arguments, _) = begin(cid, "py-raw-begin", BODY.len());
    let file = s
        .call("member", "Conversation.files.begin", arguments)
        .await
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let route = format!("/v1/conversations/{cid}/artifacts/{file}");
    let half = BODY.len() / 2;

    // upload
    let upload = |id: &str, offset: usize, bytes: &[u8]| {
        json!({"conversation_id":cid,"operation_id":id,"file_id":file,"offset":offset,"data":STANDARD.encode(bytes)})
    };
    for who in ["narrow", "outsider"] {
        let id = format!("py-upload-{who}");
        s.refused_as_http_bytes(
            who,
            "Conversation.files.upload",
            upload(&id, 0, &BODY[..half]),
            Some(&BODY[..half]),
            &format!("{route}?request_id={id}&offset=0"),
            "forbidden",
        )
        .await;
    }
    let first = s
        .call("member", "Conversation.files.upload", upload("py-upload", 0, &BODY[..half]))
        .await
        .unwrap();
    assert_eq!(first["received"], half);
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"], first);
    assert_eq!(
        s.call("member", "Conversation.files.upload", upload("py-upload", 0, &BODY[..half]))
            .await
            .unwrap()["received"],
        half,
        "an exact repeat adds nothing"
    );
    s.refused_as_http_bytes(
        "member",
        "Conversation.files.upload",
        upload("py-upload", 0, &BODY[half..]),
        Some(&BODY[half..]),
        &format!("{route}?request_id=py-upload&offset=0"),
        "conflict",
    )
    .await;
    s.refused_as_http_bytes(
        "member",
        "Conversation.files.upload",
        upload("py-upload-gap", half + 1, b"x"),
        Some(b"x"),
        &format!("{route}?request_id=py-upload-gap&offset={}", half + 1),
        "conflict",
    )
    .await;
    let mut wrong = upload("py-upload-wrong", half, b"x");
    wrong["data"] = json!("");
    s.not_sent("Conversation.files.upload", wrong).await;

    // upload_by_link
    let link = s
        .call(
            "member",
            "Conversation.files.issue_upload_link",
            json!({"conversation_id":cid,"file_id":file,"expires_in":60}),
        )
        .await
        .unwrap();
    let path = link["path"].as_str().unwrap().to_owned();
    let secret = path.rsplit('/').next().unwrap().to_owned();
    let by_link = |id: &str, bytes: &[u8]| {
        json!({"conversation_id":cid,"operation_id":id,"link":link,"offset":half,"data":STANDARD.encode(bytes)})
    };
    for who in ["narrow", "outsider"] {
        let id = format!("py-link-upload-{who}");
        let refusal = s
            .refused_as_http_bytes(
                who,
                "Conversation.files.upload_by_link",
                by_link(&id, &BODY[half..]),
                Some(&BODY[half..]),
                &format!("{path}?request_id={id}&offset={half}"),
                "forbidden",
            )
            .await;
        assert!(!refusal.text.contains(&secret), "a link never enters an error text");
    }
    let complete = s
        .call("member", "Conversation.files.upload_by_link", by_link("py-link-upload", &BODY[half..]))
        .await
        .unwrap();
    assert_eq!(complete["received"], BODY.len());
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"], complete);
    assert_eq!(
        s.call("member", "Conversation.files.upload_by_link", by_link("py-link-upload", &BODY[half..]))
            .await
            .unwrap()["received"],
        BODY.len()
    );
    s.refused_as_http_bytes(
        "member",
        "Conversation.files.upload_by_link",
        by_link("py-link-upload", b"other bytes."),
        Some(b"other bytes."),
        &format!("{path}?request_id=py-link-upload&offset={half}"),
        "conflict",
    )
    .await;
    let mut wrong = by_link("py-link-upload-wrong", b"x");
    wrong["link"]["conversation_id"] = json!("another-conversation");
    s.not_sent("Conversation.files.upload_by_link", wrong).await;
    s.call(
        "member",
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-raw-finish","file_id":file}),
    )
    .await
    .unwrap();

    // download
    let download = |offset: usize, limit: usize| json!({"conversation_id":cid,"file_id":file,"offset":offset,"limit":limit});
    let part = s
        .call("member", "Conversation.files.download", download(6, 4))
        .await
        .unwrap();
    let (bytes, marks) = s
        .http_bytes("member", None, &format!("{route}?offset=6&limit=4"))
        .await
        .unwrap();
    assert_eq!((bytes.as_slice(), marks), (&BODY[6..10], Some((6, false))));
    assert_eq!(
        part,
        json!({"data":{"bytes":STANDARD.encode(&BODY[6..10])},"offset":6,"eof":false})
    );
    assert_eq!(
        s.call("member", "Conversation.files.download", download(0, 1024)).await.unwrap(),
        json!({"data":{"bytes":STANDARD.encode(BODY)},"offset":0,"eof":true})
    );
    for who in ["narrow", "outsider"] {
        s.refused_as_http_bytes(
            who,
            "Conversation.files.download",
            download(0, 4),
            None,
            &format!("{route}?offset=0&limit=4"),
            "forbidden",
        )
        .await;
    }
    s.refused_as_http_bytes(
        "member",
        "Conversation.files.download",
        download(BODY.len() + 1, 4),
        None,
        &format!("{route}?offset={}&limit=4", BODY.len() + 1),
        "forbidden",
    )
    .await;
    s.not_sent("Conversation.files.download", download(0, 1024 * 1024 + 1)).await;

    // download_by_link: the peer gets the file with a message
    let mut draft = MessageDraft::text(MessageAudience::all(), "the raw note");
    draft.attachments.push(AttachmentRef {
        id: file.clone(),
        content_type: "application/octet-stream".into(),
        size_bytes: BODY.len() as u64,
    });
    let message = s
        .control("member")
        .await
        .send_message("py-send-raw", cid, "py-raw-message", draft)
        .await
        .unwrap()
        .message_id;
    let link = s
        .call(
            "peer",
            "Conversation.files.issue_download_link",
            json!({"conversation_id":cid,"file_id":file,"message_id":message,"expires_in":60}),
        )
        .await
        .unwrap();
    let path = link["path"].as_str().unwrap().to_owned();
    let secret = path.rsplit('/').next().unwrap().to_owned();
    let linked = |offset: usize, limit: usize| json!({"conversation_id":cid,"link":link,"offset":offset,"limit":limit});
    assert_eq!(
        s.call("peer", "Conversation.files.download_by_link", linked(0, 1024)).await.unwrap(),
        json!({"data":{"bytes":STANDARD.encode(BODY)},"offset":0,"eof":true})
    );
    assert_eq!(
        s.http_bytes("peer", None, &format!("{path}?offset=0&limit=1024")).await.unwrap(),
        (BODY.to_vec(), Some((0, true)))
    );
    for who in ["narrow", "outsider"] {
        let refusal = s
            .refused_as_http_bytes(
                who,
                "Conversation.files.download_by_link",
                linked(0, 4),
                None,
                &format!("{path}?offset=0&limit=4"),
                "forbidden",
            )
            .await;
        assert!(!refusal.text.contains(&secret));
    }
    let mut wrong = linked(0, 4);
    wrong["link"] = json!(path);
    s.not_sent("Conversation.files.download_by_link", wrong).await;

    // The largest chunk this server takes (its configured bound, 32 KiB by
    // default) in one call each way, and one byte more, which the server
    // refuses the same way on both paths.
    let large: Vec<u8> = (0..32 * 1024u32).map(|n| (n % 251) as u8).collect();
    let mut over = large.clone();
    over.push(7);
    let begun = s
        .call(
            "member",
            "Conversation.files.begin",
            json!({"conversation_id":cid,"operation_id":"py-large-begin","input":{"name":"large.bin",
                "media_type":"application/octet-stream","size":large.len(),
                "sha256":hex::encode(Sha256::digest(&large)),"to":"all"}}),
        )
        .await
        .unwrap();
    let file = begun["id"].as_str().unwrap().to_owned();
    s.refused_as_http_bytes(
        "member",
        "Conversation.files.upload",
        json!({"conversation_id":cid,"operation_id":"py-large-over","file_id":file,"offset":0,"data":STANDARD.encode(&over)}),
        Some(&over),
        &format!("/v1/conversations/{cid}/artifacts/{file}?request_id=py-large-over&offset=0"),
        "invalid-request",
    )
    .await;
    let sent = s
        .call(
            "member",
            "Conversation.files.upload",
            json!({"conversation_id":cid,"operation_id":"py-large-upload","file_id":file,"offset":0,"data":STANDARD.encode(&large)}),
        )
        .await
        .unwrap();
    assert_eq!(sent["received"], large.len());
    s.call(
        "member",
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-large-finish","file_id":file}),
    )
    .await
    .unwrap();
    let back = s
        .call(
            "member",
            "Conversation.files.download",
            json!({"conversation_id":cid,"file_id":file,"offset":0,"limit":large.len()}),
        )
        .await
        .unwrap();
    assert_eq!(back["eof"], true);
    assert_eq!(STANDARD.decode(back["data"]["bytes"].as_str().unwrap()).unwrap(), large);

    // A file larger than the helper's 64 KiB line and the server's body
    // limit: 100 KiB, which the caller sends in chunks of the server's bound,
    // one call for each, and reads back the same way.
    let whole: Vec<u8> = (0..100 * 1024u32).map(|n| (n % 241) as u8).collect();
    let begun = s
        .call(
            "member",
            "Conversation.files.begin",
            json!({"conversation_id":cid,"operation_id":"py-whole-begin","input":{"name":"whole.bin",
                "media_type":"application/octet-stream","size":whole.len(),
                "sha256":hex::encode(Sha256::digest(&whole)),"to":"all"}}),
        )
        .await
        .unwrap();
    let file = begun["id"].as_str().unwrap().to_owned();
    // One chunk over the server's body limit (64 KiB) has no public problem
    // over HTTP: the server answers 413 with no problem object.
    let response = s
        .http
        .put(format!("{}/v1/conversations/{cid}/artifacts/{file}?request_id=py-whole-over&offset=0", s.base))
        .header("content-type", "application/octet-stream")
        .bearer_auth(s.credential("member"))
        .body(whole[..70 * 1024].to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 413);
    assert!(serde_json::from_slice::<Value>(&response.bytes().await.unwrap()).is_err());
    assert_eq!(s.http("member", inspect(&file)).await.unwrap()["data"]["received"], 0);
    for (index, chunk) in whole.chunks(32 * 1024).enumerate() {
        let sent = s
            .call(
                "member",
                "Conversation.files.upload",
                json!({"conversation_id":cid,"operation_id":format!("py-whole-{index}"),"file_id":file,
                    "offset":index * 32 * 1024,"data":STANDARD.encode(chunk)}),
            )
            .await
            .unwrap();
        assert_eq!(sent["received"], index * 32 * 1024 + chunk.len());
    }
    s.call(
        "member",
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-whole-finish","file_id":file}),
    )
    .await
    .unwrap();
    let mut read = Vec::new();
    loop {
        let part = s
            .call(
                "member",
                "Conversation.files.download",
                json!({"conversation_id":cid,"file_id":file,"offset":read.len(),"limit":32 * 1024}),
            )
            .await
            .unwrap();
        read.extend(STANDARD.decode(part["data"]["bytes"].as_str().unwrap()).unwrap());
        if part["eof"] == true {
            break;
        }
        assert!(read.len() < whole.len());
    }
    assert_eq!(read, whole);
    // One read that asks for more than the server's bound is refused by the
    // server, the same on both paths.
    s.refused_as_http_bytes(
        "member",
        "Conversation.files.download",
        json!({"conversation_id":cid,"file_id":file,"offset":0,"limit":whole.len()}),
        None,
        &format!("/v1/conversations/{cid}/artifacts/{file}?offset=0&limit={}", whole.len()),
        "invalid-request",
    )
    .await;
    // A file of no bytes does not exist on this server: the server refuses
    // its begin, the same on both paths, so the refusal of empty data by the
    // package shuts out nothing the server would take.
    let (arguments, operation) = begin(&cid, "py-empty-begin", 0);
    s.refused_as_http("member", "Conversation.files.begin", arguments, operation, "invalid-request")
        .await;
    // A read may ask for the server's bound and not for more; the largest
    // number the package lets through is refused by the server on both paths.
    for (limit, served) in [(32 * 1024u64, true), (32 * 1024 + 1, false), (1024 * 1024, false)] {
        let arguments = json!({"conversation_id":cid,"file_id":file,"offset":0,"limit":limit});
        let operation = json!({"op":"artifact_get","conversation_id":cid,"artifact_id":file,"offset":0,"limit":limit});
        if served {
            let part = s
                .reads_as_http("member", "Conversation.files.read", arguments, operation, "artifact_chunk")
                .await;
            assert_eq!(STANDARD.decode(part["data"].as_str().unwrap()).unwrap(), &whole[..32 * 1024]);
        } else {
            s.refused_as_http("member", "Conversation.files.read", arguments, operation, "invalid-request")
                .await;
        }
    }
    // append carries the server's whole bound (32 KiB) in one call.
    let full = s
        .call(
            "member",
            "Conversation.files.begin",
            json!({"conversation_id":cid,"operation_id":"py-full-begin","input":{"name":"full.bin",
                "media_type":"application/octet-stream","size":32 * 1024,
                "sha256":hex::encode(Sha256::digest(&whole[..32 * 1024])),"to":"all"}}),
        )
        .await
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let appended = s
        .call(
            "member",
            "Conversation.files.append",
            json!({"conversation_id":cid,"operation_id":"py-full-append","file_id":full,"offset":0,"data":STANDARD.encode(&whole[..32 * 1024])}),
        )
        .await
        .unwrap();
    assert_eq!(appended["received"], 32 * 1024);
    // Through the function that bare 413 is a refusal like any other: the
    // public problem the server's table has for the status, nothing stored,
    // and the client goes on working.
    let refusal = s
        .call(
            "member",
            "Conversation.files.upload",
            json!({"conversation_id":cid,"operation_id":"py-whole-over","file_id":file,"offset":0,"data":STANDARD.encode(&whole[..70 * 1024])}),
        )
        .await
        .expect_err("a chunk over the server's body limit");
    assert_eq!(
        (refusal.kind.as_str(), refusal.certainty.as_str(), refusal.problem.clone()),
        ("validation", "refused", Some((413, "validation".to_owned(), "request_too_large".to_owned()))),
        "{refusal:?}"
    );
    assert_eq!(refusal.operation["id"], "py-whole-over");
    // The same for an append inside an operation: the package has no bound of
    // its own below a MiB, so 70 KiB goes through the helper to the server,
    // and the server's answer for a body over its limit comes back.
    let data = STANDARD.encode(&whole[..70 * 1024]);
    let raw = s
        .raw_operation(
            "member",
            json!({"op":"artifact_append","request_id":"py-append-over-http","conversation_id":cid,"artifact_id":file,"offset":0,"data":data}),
        )
        .await;
    assert_eq!(raw, 413, "the server's own answer to an operation over its body limit");
    let refusal = s
        .call(
            "member",
            "Conversation.files.append",
            json!({"conversation_id":cid,"operation_id":"py-append-over","file_id":file,"offset":0,"data":data}),
        )
        .await
        .expect_err("an append over the server's body limit");
    assert_eq!(
        (refusal.kind.as_str(), refusal.certainty.as_str(), refusal.problem.clone()),
        ("validation", "refused", Some((413, "validation".to_owned(), "request_too_large".to_owned()))),
        "{refusal:?}"
    );
    assert_eq!(refusal.operation["id"], "py-append-over");
    // One byte over the server's chunk bound, below its body limit: sent, and
    // refused by the server on both paths. A file that has no byte yet, so
    // that the size is what the server judges.
    let file = s
        .call(
            "member",
            "Conversation.files.begin",
            json!({"conversation_id":cid,"operation_id":"py-over-begin","input":{"name":"over.bin",
                "media_type":"application/octet-stream","size":40 * 1024,
                "sha256":hex::encode(Sha256::digest(&whole[..40 * 1024])),"to":"all"}}),
        )
        .await
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (arguments, operation) = (
        json!({"conversation_id":cid,"operation_id":"py-append-33k","file_id":file,"offset":0,"data":STANDARD.encode(&whole[..32 * 1024 + 1])}),
        json!({"op":"artifact_append","request_id":"py-append-33k","conversation_id":cid,"artifact_id":file,"offset":0,"data":STANDARD.encode(&whole[..32 * 1024 + 1])}),
    );
    s.refused_as_http("member", "Conversation.files.append", arguments, operation, "invalid-request")
        .await;
    s.reads_as_http(
        "member",
        "Conversation.files.inspect",
        json!({"conversation_id":cid,"file_id":file}),
        inspect(&file),
        "artifact",
    )
    .await;
}

/// One whole MiB in one call each way, on the plain route and on a link: the
/// bound of the byte routes and of the helper's line. The server is
/// configured with a chunk bound of 1 MiB, the largest it accepts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_file_chunk_of_one_mib_goes_both_ways() {
    let mut s = Stage::start_with_chunk_bound(Some(1024 * 1024)).await;
    let cid = s.conversation("python-mib-room", &["peer"]).await;
    let mib: Vec<u8> = (0..1024 * 1024u32).map(|n| (n % 239) as u8).collect();
    let whole: Vec<u8> = mib.iter().chain(&mib).copied().collect();
    let begun = s
        .call(
            "member",
            "Conversation.files.begin",
            json!({"conversation_id":cid,"operation_id":"py-mib-begin","input":{"name":"two-mib.bin",
                "media_type":"application/octet-stream","size":whole.len(),
                "sha256":hex::encode(Sha256::digest(&whole)),"to":"all"}}),
        )
        .await
        .unwrap();
    let file = begun["id"].as_str().unwrap().to_owned();
    let first = s
        .call(
            "member",
            "Conversation.files.upload",
            json!({"conversation_id":cid,"operation_id":"py-mib-upload","file_id":file,"offset":0,"data":STANDARD.encode(&mib)}),
        )
        .await
        .unwrap();
    assert_eq!(first["received"], mib.len());
    let link = s
        .call(
            "member",
            "Conversation.files.issue_upload_link",
            json!({"conversation_id":cid,"file_id":file,"expires_in":60}),
        )
        .await
        .unwrap();
    let second = s
        .call(
            "member",
            "Conversation.files.upload_by_link",
            json!({"conversation_id":cid,"operation_id":"py-mib-link","link":link,"offset":mib.len(),"data":STANDARD.encode(&mib)}),
        )
        .await
        .unwrap();
    assert_eq!(second["received"], whole.len());
    // An append inside an operation carries more than 64 KiB on this server:
    // 100 KiB in one call, through the helper.
    let second_file = s
        .call(
            "member",
            "Conversation.files.begin",
            json!({"conversation_id":cid,"operation_id":"py-mib-begin-2","input":{"name":"hundred-kib.bin",
                "media_type":"application/octet-stream","size":100 * 1024,
                "sha256":hex::encode(Sha256::digest(&mib[..100 * 1024])),"to":"all"}}),
        )
        .await
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let appended = s
        .call(
            "member",
            "Conversation.files.append",
            json!({"conversation_id":cid,"operation_id":"py-mib-append","file_id":second_file,"offset":0,"data":STANDARD.encode(&mib[..100 * 1024])}),
        )
        .await
        .unwrap();
    assert_eq!(appended["received"], 100 * 1024);
    s.call(
        "member",
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-mib-finish-2","file_id":second_file}),
    )
    .await
    .unwrap();
    // One byte more than a MiB is refused by the package: nothing is sent.
    s.not_sent(
        "Conversation.files.append",
        json!({"conversation_id":cid,"operation_id":"py-mib-append-over","file_id":file,"offset":0,"data":STANDARD.encode(&[mib.as_slice(), &[1]].concat())}),
    )
    .await;
    let mut over = mib.clone();
    over.push(1);
    s.not_sent(
        "Conversation.files.upload",
        json!({"conversation_id":cid,"operation_id":"py-mib-over","file_id":file,"offset":0,"data":STANDARD.encode(&over)}),
    )
    .await;
    s.call(
        "member",
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-mib-finish","file_id":file}),
    )
    .await
    .unwrap();
    let back = s
        .call(
            "member",
            "Conversation.files.download",
            json!({"conversation_id":cid,"file_id":file,"offset":0,"limit":mib.len()}),
        )
        .await
        .unwrap();
    assert_eq!((back["offset"].as_u64(), back["eof"].as_bool()), (Some(0), Some(false)));
    assert_eq!(STANDARD.decode(back["data"]["bytes"].as_str().unwrap()).unwrap(), mib);
    s.not_sent(
        "Conversation.files.download",
        json!({"conversation_id":cid,"file_id":file,"offset":0,"limit":mib.len() + 1}),
    )
    .await;
    let mut draft = MessageDraft::text(MessageAudience::all(), "two MiB");
    draft.attachments.push(AttachmentRef {
        id: file.clone(),
        content_type: "application/octet-stream".into(),
        size_bytes: whole.len() as u64,
    });
    let message = s
        .control("member")
        .await
        .send_message("py-mib-send", &cid, "py-mib-message", draft)
        .await
        .unwrap()
        .message_id;
    let link = s
        .call(
            "peer",
            "Conversation.files.issue_download_link",
            json!({"conversation_id":cid,"file_id":file,"message_id":message,"expires_in":60}),
        )
        .await
        .unwrap();
    let rest = s
        .call(
            "peer",
            "Conversation.files.download_by_link",
            json!({"conversation_id":cid,"link":link,"offset":mib.len(),"limit":mib.len()}),
        )
        .await
        .unwrap();
    assert_eq!((rest["offset"].as_u64(), rest["eof"].as_bool()), (Some(mib.len() as u64), Some(true)));
    assert_eq!(STANDARD.decode(rest["data"]["bytes"].as_str().unwrap()).unwrap(), mib);
    s.finish(&[
        "Conversation.files.begin",
        "Conversation.files.upload",
        "Conversation.files.issue_upload_link",
        "Conversation.files.upload_by_link",
        "Conversation.files.append",
        "Conversation.files.finish",
        "Conversation.files.download",
        "Conversation.files.issue_download_link",
        "Conversation.files.download_by_link",
    ])
    .await;
}

/// The server checks one file of a tenant at a time. While the check of
/// another file is held, a read is answered "come again" and the package hands
/// that on without repeating; the same call after the check is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_file_read_is_refused_while_a_file_check_is_held() {
    use std::sync::{mpsc, Arc, Mutex};
    let mut s = Stage::start().await;
    let cid = s.conversation("python-held-room", &["peer"]).await;
    let sha256 = hex::encode(Sha256::digest(BODY));
    let half = BODY.len() / 2;
    let mut files = Vec::new();
    for name in ["a", "b"] {
        let begun = s
            .http("member", json!({"op":"artifact_begin","to":"all","request_id":format!("held-begin-{name}"),
                "conversation_id":cid,"name":"note.bin","media_type":"application/octet-stream","size":BODY.len(),"sha256":sha256}))
            .await
            .unwrap();
        let file = begun["data"]["id"].as_str().unwrap().to_owned();
        // Two pieces: the held check of B stands between them.
        for (piece, range) in [(0, 0..half), (1, half..BODY.len())] {
            s.http("member", json!({"op":"artifact_append","request_id":format!("held-append-{name}-{piece}"),
                "conversation_id":cid,"artifact_id":file,"offset":range.start,"data":STANDARD.encode(&BODY[range])}))
                .await
                .unwrap();
        }
        files.push(file);
    }
    let (a, b) = (files[0].clone(), files[1].clone());
    let finish = |name: &str, file: &str| json!({"op":"artifact_finish","request_id":format!("held-finish-{name}"),"conversation_id":cid,"artifact_id":file});
    assert_eq!(s.http("member", finish("a", &a)).await.unwrap()["data"]["state"], "ready");
    let mut draft = MessageDraft::text(MessageAudience::all(), "file a");
    draft.attachments.push(AttachmentRef {
        id: a.clone(),
        content_type: "application/octet-stream".into(),
        size_bytes: BODY.len() as u64,
    });
    let message = s
        .control("member")
        .await
        .send_message("held-send", &cid, "held-message", draft)
        .await
        .unwrap()
        .message_id;
    let link = s
        .call(
            "peer",
            "Conversation.files.issue_download_link",
            json!({"conversation_id":cid,"file_id":a,"message_id":message,"expires_in":300}),
        )
        .await
        .unwrap();

    let watched = b.clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    s.f.server
        .store
        .set_artifact_verification_hook_for_test(Some(Arc::new(move |id| {
            if id == watched {
                entered.lock().unwrap().take().unwrap().send(()).unwrap();
                held.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(60))
                    .expect("the held check is released");
            }
        })))
        .unwrap();
    let finishing = s.http_later("member", finish("b", &b));
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the check of B is entered")
        .unwrap();

    let reads = [
        ("Conversation.files.read", json!({"conversation_id":cid,"file_id":a,"offset":0,"limit":1024}), false),
        ("Conversation.files.read_by_link", json!({"conversation_id":cid,"file_id":a,"link":link["path"],"offset":0,"limit":1024}), false),
        ("Conversation.files.download", json!({"conversation_id":cid,"file_id":a,"offset":0,"limit":1024}), true),
        ("Conversation.files.download_by_link", json!({"conversation_id":cid,"link":link,"offset":0,"limit":1024}), true),
    ];
    let public = connect_protocol::canonical_http::Problem::from_error(
        &connect_protocol::Error::new("capacity-exceeded", "compared"),
    );
    assert_eq!((public.category.as_str(), public.reason.as_str()), ("capacity", "capacity_exceeded"));
    for (function, arguments, _) in &reads {
        let refusal = s
            .call("peer", function, arguments.clone())
            .await
            .expect_err("a read beside a held check is told to come again");
        assert_eq!(
            (refusal.kind.as_str(), refusal.certainty.as_str(), refusal.problem.clone(), &refusal.operation),
            (
                "application",
                "read-only",
                Some((u64::from(public.code), "capacity".into(), "capacity_exceeded".into())),
                &Value::Null
            ),
            "{function}"
        );
    }
    // HTTP says the same at this moment, with the server's own name for it.
    assert_eq!(
        s.http("peer", json!({"op":"artifact_get","conversation_id":cid,"artifact_id":a,"offset":0,"limit":1024}))
            .await
            .unwrap_err()
            .0,
        "capacity-exceeded"
    );
    assert!(!finishing.is_finished(), "the check of B is still held");

    release.send(()).unwrap();
    let finished = finishing.await.unwrap();
    assert_eq!(finished["result"]["Ok"]["data"]["state"], "ready", "{finished}");
    s.f.server
        .store
        .set_artifact_verification_hook_for_test(None)
        .unwrap();
    for (function, arguments, raw) in &reads {
        let served = s
            .call("peer", function, arguments.clone())
            .await
            .unwrap_or_else(|refusal| panic!("{function} again: {refusal:?}"));
        let data = if *raw { &served["data"]["bytes"] } else { &served["data"] };
        assert_eq!(data, STANDARD.encode(BODY).as_str(), "{function}");
        assert_eq!(served["eof"], true);
    }
    s.finish(&[
        "Conversation.files.issue_download_link",
        "Conversation.files.read",
        "Conversation.files.read_by_link",
        "Conversation.files.download",
        "Conversation.files.download_by_link",
    ])
    .await;
}

/// A link the running server issued goes through the helper's bytes verb in
/// both directions: the bytes arrive, and they are the bytes plain HTTP gives
/// for the same link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_file_link_from_the_server_goes_through_the_bytes_verb() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-link-room", &["peer"]).await;
    let whole: Vec<u8> = (0..3000u32).map(|n| (n % 233) as u8).collect();
    let file = s
        .call(
            "member",
            "Conversation.files.begin",
            json!({"conversation_id":cid,"operation_id":"py-link-begin","input":{"name":"link.bin",
                "media_type":"application/octet-stream","size":whole.len(),
                "sha256":hex::encode(Sha256::digest(&whole)),"to":"all"}}),
        )
        .await
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let up = s
        .call(
            "member",
            "Conversation.files.issue_upload_link",
            json!({"conversation_id":cid,"file_id":file,"expires_in":60}),
        )
        .await
        .unwrap();
    // The server's link, not one written by the test: several hundred
    // characters of path.
    assert!(up["path"].as_str().unwrap().len() > 512, "a real link");
    let sent = s
        .call(
            "member",
            "Conversation.files.upload_by_link",
            json!({"conversation_id":cid,"operation_id":"py-link-upload","link":up,"offset":0,"data":STANDARD.encode(&whole)}),
        )
        .await
        .unwrap();
    assert_eq!(sent["received"], whole.len());
    s.call(
        "member",
        "Conversation.files.finish",
        json!({"conversation_id":cid,"operation_id":"py-link-finish","file_id":file}),
    )
    .await
    .unwrap();
    let mut draft = MessageDraft::text(MessageAudience::all(), "by link");
    draft.attachments.push(AttachmentRef {
        id: file.clone(),
        content_type: "application/octet-stream".into(),
        size_bytes: whole.len() as u64,
    });
    let message = s
        .control("member")
        .await
        .send_message("py-link-send", &cid, "py-link-message", draft)
        .await
        .unwrap()
        .message_id;
    let down = s
        .call(
            "peer",
            "Conversation.files.issue_download_link",
            json!({"conversation_id":cid,"file_id":file,"message_id":message,"expires_in":60}),
        )
        .await
        .unwrap();
    let path = down["path"].as_str().unwrap().to_owned();
    assert!(path.len() > 512, "a real link");
    let got = s
        .call(
            "peer",
            "Conversation.files.download_by_link",
            json!({"conversation_id":cid,"link":down,"offset":1000,"limit":5000}),
        )
        .await
        .unwrap();
    assert_eq!((got["offset"].as_u64(), got["eof"].as_bool()), (Some(1000), Some(true)));
    let bytes = STANDARD.decode(got["data"]["bytes"].as_str().unwrap()).unwrap();
    assert_eq!(bytes, &whole[1000..]);
    let (plain, marks) = s
        .http_bytes("peer", None, &format!("{path}?offset=1000&limit=5000"))
        .await
        .unwrap();
    assert_eq!((plain, marks), (bytes, Some((1000, true))));
    s.finish(&[
        "Conversation.files.begin",
        "Conversation.files.issue_upload_link",
        "Conversation.files.upload_by_link",
        "Conversation.files.finish",
        "Conversation.files.issue_download_link",
        "Conversation.files.download_by_link",
    ])
    .await;
}

/// A request the helper cannot read is refused by the helper before anything
/// is sent, and the same helper process answers the next call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_malformed_request_leaves_the_helper_alive() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-malformed-room", &["peer"]).await;
    let read = json!({"conversation_id":cid});
    let before = s.call("member", "Conversation.membership.snapshot", read.clone()).await.unwrap();
    for line in [
        json!({"type":"application","operation":{"op":"no_such_operation"}}),
        json!({"type":"application","operation":{"op":"availability_get","identity_id":"x","more":1}}),
        json!({"type":"application","operation":"availability_get"}),
        json!({"type":"application_bytes","direction":"sideways","conversation_id":cid,"artifact_id":"art_1","offset":0,"limit":1}),
        json!({"type":"application_bytes","direction":"download","conversation_id":cid,"artifact_id":"art_1","offset":0,"limit":0}),
    ] {
        let refusal = s
            .helper_line("member", line.clone())
            .await
            .expect_err("a malformed request");
        // Refused by the helper itself: no problem of the server, and the
        // certainty says that nothing was sent or that nothing can have changed.
        assert_eq!((refusal.kind.as_str(), &refusal.problem), ("validation", &None), "{line}: {refusal:?}");
        assert!(matches!(refusal.certainty.as_str(), "not-submitted" | "read-only"), "{line}: {refusal:?}");
        // The same client, and so the same helper process, answers again.
        let after = s.call("member", "Conversation.membership.snapshot", read.clone()).await.unwrap();
        assert_eq!(after["members"], before["members"], "after {line}");
    }
    s.finish(&["Conversation.membership.snapshot"]).await;
}
