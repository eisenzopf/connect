//! Group `records`: fetching a recording, downloading a referenced record,
//! and the two record changes of `AdministrativeClient`.
use super::*;
use connect_client::canonical::CanonicalHttpClient;
use connect_client::sdk::{
    CanonicalRecordSelector, DeleteRecord, ErrorKind, RecordingDelivery, RedactRecord,
};
use connect_protocol::record_mutations::{Mode, RemoteDeletion, Source, Target};
use connect_protocol::{
    session_control::{Action, Request},
    session_decisions::{Decision, Request as DecisionRequest},
};
use connect_store::records::{RecordBytes, RecordMutationKind, RecordScope};

struct Made {
    cid: String,
    sid: String,
    uuid: String,
    own: String,
    revision: u64,
}
/// A Session that was invited and cancelled leaves a record of its metadata.
/// This ground is laid over the canonical HTTP commands; the functions under
/// test are not used for it.
async fn make(f: &Fixture) -> Made {
    let mut client = CanonicalHttpClient::open(application(f, &f.client))
        .await
        .unwrap();
    let mut create =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("w3-record-room", create)
        .await
        .unwrap();
    let participant = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let own = participant(&f.client.identity_id);
    let sid = "w3-record-session".to_owned();
    client
        .session_command(Request {
            operation_id: "w3-record-invite".into(),
            conversation_id: room.id.clone(),
            session_id: sid.clone(),
            by_participant: Some(own.clone()),
            expected_revision: None,
            action: Action::Invite {
                participants: vec![participant(&f.peer.identity_id)],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["opus"]}),
            },
        })
        .await
        .unwrap();
    client
        .decide_session_invitation(DecisionRequest {
            operation_id: "w3-record-cancel".into(),
            conversation_id: room.id.clone(),
            session_id: sid.clone(),
            decision: Decision::Cancel,
            by_participant: Some(own.clone()),
            expected_revision: None,
            reason_code: 487,
            reason: "metadata only".into(),
        })
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let (uuid, revision) = loop {
        let page = client
            .conversation_records(
                &room.id,
                rvoip_uctp::v2::payloads::ConversationGet {
                    page: None,
                    limit: Some(100),
                },
            )
            .await
            .unwrap();
        if let Some(connect_protocol::events::RecordAvailability::Ready {
            uuid, revision, ..
        }) = page.records.into_iter().find(|r| r.session_id() == sid)
        {
            break (uuid, revision);
        }
        assert!(tokio::time::Instant::now() < deadline, "no record");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    Made {
        cid: room.id,
        sid,
        uuid,
        own,
        revision,
    }
}
/// Makes the record larger than an answer may carry, through the trusted
/// store, so that the server answers a fetch with a reference.
fn enlarge(f: &Fixture, made: &Made) {
    let store = &f.server.store;
    let handle = store
        .list_records("tnt_default", &made.cid, Some(&made.sid))
        .unwrap()
        .pop()
        .unwrap();
    store
        .mutate_record(
            &RecordScope {
                tenant_id: "tnt_default".into(),
                conversation_id: made.cid.clone(),
                session_id: made.sid.clone(),
            },
            "w3-transport-fixture",
            RecordMutationKind::Redact,
            "w3-transport-fixture-v1",
            &handle,
            |bytes| {
                let mut body: Value = serde_json::from_slice(&bytes.body).unwrap();
                body["analysis"][0]["body"]["transport_fixture_padding"] =
                    json!("p".repeat(256 * 1024));
                Ok(Some(RecordBytes {
                    uuid: bytes.uuid.clone(),
                    body: serde_json::to_vec(&body).unwrap(),
                    manifest: bytes.manifest.clone(),
                }))
            },
        )
        .unwrap();
}
pub(crate) async fn functions_match_http() {
    let mut f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    f.config.bind = f.server.address;
    f.config.http_bind = f.server.http_address;
    f.config.record_https = Some(connect_server::canonical::RecordHttpsConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        server_name: "localhost".into(),
        capacity: 8,
        ttl_seconds: 30,
    });
    f.server.shutdown().await.unwrap();
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    let made = make(&f).await;
    let tenant = || "tnt_default".parse().unwrap();

    let reader = sdk::Client::connect(f.client.clone(), tenant())
        .await
        .unwrap();
    let session = reader
        .conversation_by_id(made.cid.parse().unwrap())
        .session_by_id(made.sid.parse().unwrap());
    // Somebody who is no member of the conversation.
    let stranger = f
        .server
        .store
        .create_identity("w3-record-stranger")
        .unwrap()
        .id;
    let outsider = sdk::Client::connect(
        party(&f, &stranger, 1, Scope::collaboration(vec!["*".into()])),
        tenant(),
    )
    .await
    .unwrap();
    let outside = outsider
        .conversation_by_id(made.cid.parse().unwrap())
        .session_by_id(made.sid.parse().unwrap());
    let selector = || CanonicalRecordSelector {
        uuid: Some(made.uuid.clone()),
        ..Default::default()
    };

    // recording.fetch, answered with the record itself.
    let RecordingDelivery::Inline(first) = session
        .fetch_recording(selector(), options())
        .await
        .unwrap()
    else {
        panic!("a small record comes with the answer")
    };
    assert_eq!(first.uuid, made.uuid);
    let body: Value = serde_json::from_str(&first.body).unwrap();
    assert_eq!(body["uuid"], made.uuid);
    assert_refused(
        outside.fetch_recording(selector(), options()).await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        None,
    );
    assert_refused(
        session
            .fetch_recording(
                CanonicalRecordSelector {
                    uuid: Some("6b0f3c1e-5d2a-4c7e-9a41-0d2f4b8c9e10".into()),
                    ..Default::default()
                },
                options(),
            )
            .await,
        404,
        "record_not_found",
        ErrorKind::Application,
        None,
    );
    assert_not_sent(
        session
            .fetch_recording(CanonicalRecordSelector::default(), options())
            .await,
        ErrorKind::Validation,
    );

    // The helper's line for the same fetch.
    let fetch = || json!({"type":"recording_fetch","conversation_id":made.cid,"session_id":made.sid,"selector":{"uuid":made.uuid}});
    let inline = line(&reader, fetch()).await.unwrap();
    assert_eq!(inline["delivery"], "inline");
    assert_eq!(inline["record"]["content_hash"], first.content_hash);
    assert_eq!(inline["record"]["body"], first.body);
    line_refused(
        line(&reader, json!({"type":"recording_fetch","conversation_id":made.cid,"session_id":made.sid,"selector":{"name":"x"}})).await,
    );
    // record.redact
    let curator = administrative(
        &f,
        party(
            &f,
            &f.client.identity_id,
            2,
            Scope {
                operations: vec![
                    "record_get".into(),
                    "record_redact".into(),
                    "record_delete".into(),
                ],
                recipients: vec![],
            },
        ),
    )
    .await;
    let plain = administrative(
        &f,
        party(
            &f,
            &f.client.identity_id,
            3,
            Scope::collaboration(vec!["*".into()]),
        ),
    )
    .await;
    let redaction = |revision| RedactRecord {
        conversation_id: made.cid.clone(),
        session_id: made.sid.clone(),
        expected_revision: revision,
        sources: vec![Source {
            target: Target::Participant {
                participant_id: made.own.clone(),
                membership_epoch: 1,
            },
            mode: Mode::Metadata,
        }],
    };
    assert_refused(
        plain
            .redact_record(
                &made.uuid,
                redaction(made.revision),
                mutation("w3-redact-plain"),
            )
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("record.redact", "w3-redact-plain")),
    );
    assert_refused(
        curator
            .redact_record(
                "6b0f3c1e-5d2a-4c7e-9a41-0d2f4b8c9e10",
                redaction(made.revision),
                mutation("w3-redact-unknown"),
            )
            .await,
        404,
        "resource_not_found",
        ErrorKind::Application,
        Some(("record.redact", "w3-redact-unknown")),
    );
    // A body over the listener's 65,536 bytes, the server's hard maximum for
    // this route, is refused before sending.
    let mut huge = redaction(made.revision);
    huge.conversation_id = "c".repeat(70_000);
    assert_not_sent(
        curator
            .redact_record(&made.uuid, huge, mutation("w3-redact-huge"))
            .await,
        ErrorKind::Validation,
    );
    let receipt = curator
        .redact_record(&made.uuid, redaction(made.revision), mutation("w3-redact"))
        .await
        .unwrap();
    assert_eq!(receipt.operation_id, "w3-redact");
    assert_eq!(receipt.uuid, made.uuid);
    assert_eq!(receipt.action, "redact");
    assert_eq!(receipt.revision, made.revision + 1);
    assert!(receipt.remote_deletion == RemoteDeletion::NotAttempted);
    let again = curator
        .redact_record(&made.uuid, redaction(made.revision), mutation("w3-redact"))
        .await
        .unwrap();
    assert!(again == receipt, "the repeat answers the original receipt");
    assert_refused(
        curator
            .redact_record(
                &made.uuid,
                redaction(made.revision + 1),
                mutation("w3-redact"),
            )
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("record.redact", "w3-redact")),
    );
    // The record the server now gives is another one: the participant is gone.
    let RecordingDelivery::Inline(second) = session
        .fetch_recording(selector(), options())
        .await
        .unwrap()
    else {
        panic!("a small record comes with the answer")
    };
    assert_ne!(second.content_hash, first.content_hash);
    let body: Value = serde_json::from_str(&second.body).unwrap();
    assert!(!body["parties"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p["connect_participant_id"] == made.own));

    // recording.fetch answered with a reference, and record.download.
    enlarge(&f, &made);
    let RecordingDelivery::Url(reference) = session
        .fetch_recording(selector(), options())
        .await
        .unwrap()
    else {
        panic!("a large record comes as a reference")
    };
    assert!(!format!("{reference:?}").contains("record-references"));
    let bytes = reader.download_record(&reference, options()).await.unwrap();
    assert_eq!(bytes.media_type, "application/vcon+json");
    assert!(bytes.data.len() > 256 * 1024);
    // The helper keeps the reference under a handle and reads by it.
    let by_url = line(&reader, fetch()).await.unwrap();
    assert_eq!(by_url["delivery"], "url");
    let handle = by_url["reference"].as_str().unwrap().to_owned();
    assert!(!by_url.to_string().contains("record-references"));
    let read = line(
        &reader,
        json!({"type":"record_download","reference":handle}),
    )
    .await
    .unwrap();
    assert_eq!(read["media_type"], "application/vcon+json");
    assert!(STANDARD.decode(read["data"].as_str().unwrap()).unwrap() == bytes.data);
    line_refused(
        line(
            &reader,
            json!({"type":"record_download","reference":"ref_00000000000000000000000000000000"}),
        )
        .await,
    );
    assert_refused(
        line(&outsider, fetch()).await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        None,
    );
    let body: Value = serde_json::from_slice(&bytes.data).unwrap();
    assert_eq!(body["uuid"], made.uuid);
    assert_refused(
        outsider.download_record(&reference, options()).await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        None,
    );

    // record.delete
    let deletion = |revision| DeleteRecord {
        conversation_id: made.cid.clone(),
        session_id: made.sid.clone(),
        expected_revision: revision,
    };
    let current = made.revision + 2;
    // Somebody who took part may remove what is theirs, not the whole record:
    // that takes the administrator of records.
    let keeper = administrative(&f, party(&f, &f.client.identity_id, 4, Scope::operator())).await;
    assert_refused(
        curator
            .delete_record(&made.uuid, deletion(current), mutation("w3-delete-part"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("record.delete", "w3-delete-part")),
    );
    assert_refused(
        plain
            .delete_record(&made.uuid, deletion(current), mutation("w3-delete-plain"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("record.delete", "w3-delete-plain")),
    );
    assert_refused(
        keeper
            .delete_record(
                &made.uuid,
                deletion(made.revision),
                mutation("w3-delete-stale"),
            )
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("record.delete", "w3-delete-stale")),
    );
    let deleted = keeper
        .delete_record(&made.uuid, deletion(current), mutation("w3-delete"))
        .await
        .unwrap();
    assert_eq!(deleted.action, "delete");
    assert_eq!(deleted.revision, current + 1);
    let again = keeper
        .delete_record(&made.uuid, deletion(current), mutation("w3-delete"))
        .await
        .unwrap();
    assert!(again == deleted, "the repeat answers the original receipt");
    assert_refused(
        keeper
            .delete_record(&made.uuid, deletion(current + 1), mutation("w3-delete"))
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("record.delete", "w3-delete")),
    );
    // Deleted: the server has no record to give, and the reference is void.
    assert_refused(
        session.fetch_recording(selector(), options()).await,
        404,
        "record_not_found",
        ErrorKind::Application,
        None,
    );
    assert_refused(
        reader.download_record(&reference, options()).await,
        404,
        "resource_not_found",
        ErrorKind::Application,
        None,
    );

    // The helper lines of the two record changes: the same request under the
    // same ID answers the original receipt.
    same(
        admin_line(&curator, json!({"type":"administration_http","route":"record.redact","id":made.uuid,"body":{"conversation_id":made.cid,"session_id":made.sid,"expected_revision":made.revision,"sources":redaction(made.revision).sources},"mutation":{"operation_id":"w3-redact"}})).await,
        &receipt,
    );
    same(
        admin_line(&keeper, json!({"type":"administration_http","route":"record.delete","id":made.uuid,"body":{"conversation_id":made.cid,"session_id":made.sid,"expected_revision":current},"mutation":{"operation_id":"w3-delete"}})).await,
        &deleted,
    );
    line_refused(
        admin_line(&keeper, json!({"type":"administration_http","route":"record.delete","body":{"conversation_id":made.cid,"session_id":made.sid,"expected_revision":current},"mutation":{"operation_id":"w3-line-8"}})).await,
    );
    keeper.close(options()).await.unwrap();
    curator.close(options()).await.unwrap();
    plain.close(options()).await.unwrap();
    reader.close(options()).await.unwrap();
    outsider.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
