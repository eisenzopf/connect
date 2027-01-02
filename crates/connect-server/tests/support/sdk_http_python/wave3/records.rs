//! Group `records`: fetching a recording, downloading a referenced record,
//! and the two record changes of the administrative client.
use super::*;
use connect_protocol::record_mutations::{Mode, Source, Target};
use connect_protocol::{
    session_control::{Action, Request},
    session_decisions::{Decision, Request as DecisionRequest},
};
use connect_store::records::{RecordBytes, RecordMutationKind, RecordScope};

const FETCH: &str = "Session.recordings.fetch";
const DOWNLOAD: &str = "Client.records.download";
const REDACT: &str = "AdministrativeClient.records.redact";
const DELETE: &str = "AdministrativeClient.records.delete";
const ABSENT: &str = "6b0f3c1e-5d2a-4c7e-9a41-0d2f4b8c9e10";

struct Made {
    cid: String,
    sid: String,
    uuid: String,
    own: String,
    revision: u64,
}
/// A Session that was invited and cancelled leaves a record of its metadata.
/// Laid over the canonical HTTP commands, as the Rust functions' test lays
/// it; the functions under test are not used for it.
async fn make(s: &Stage) -> Made {
    let f = &s.f;
    let mut client = s.control("member").await;
    let mut create = CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = client.create_conversation("py-record-room", create).await.unwrap();
    let participant = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let own = participant(&f.client.identity_id);
    let sid = "py-record-session".to_owned();
    client
        .session_command(Request {
            operation_id: "py-record-invite".into(),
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
            operation_id: "py-record-cancel".into(),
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
        if let Some(connect_protocol::events::RecordAvailability::Ready { uuid, revision, .. }) =
            page.records.into_iter().find(|r| r.session_id() == sid)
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
            "py-transport-fixture",
            RecordMutationKind::Redact,
            "py-transport-fixture-v1",
            &handle,
            |bytes| {
                let mut body: Value = serde_json::from_slice(&bytes.body).unwrap();
                body["analysis"][0]["body"]["transport_fixture_padding"] = json!("p".repeat(256 * 1024));
                Ok(Some(RecordBytes {
                    uuid: bytes.uuid.clone(),
                    body: serde_json::to_vec(&body).unwrap(),
                    manifest: bytes.manifest.clone(),
                }))
            },
        )
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_records_functions_match_http() {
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
    f.server = RunningCanonicalServer::start(f.config.clone()).await.unwrap();
    let me = f.client.identity_id.clone();
    let curating = Scope {
        operations: ["record_get", "record_redact", "record_delete"].map(String::from).to_vec(),
        recipients: vec![],
    };
    let mut s = Stage::on(
        f,
        vec![
            // Somebody who took part and may change what is theirs.
            ("curator", me.clone(), curating),
            ("plain", me.clone(), everyone()),
            // The administrator of records.
            ("keeper", me, Scope::operator()),
        ],
        &["curator", "plain", "keeper"],
    )
    .await;
    let made = make(&s).await;
    let fetch = |uuid: &str| json!({"conversation_id":made.cid,"session_id":made.sid,"selector":{"uuid":uuid}});

    // recording.fetch, answered with the record itself.
    let first = s.call("member", FETCH, fetch(&made.uuid)).await.unwrap();
    assert_eq!(first["delivery"], "inline");
    assert_eq!(first["record"]["uuid"], made.uuid);
    let body: Value = serde_json::from_str(first["record"]["body"].as_str().unwrap()).unwrap();
    assert_eq!(body["uuid"], made.uuid);
    // `outsider` is no member of the conversation.
    refused(s.call("outsider", FETCH, fetch(&made.uuid)).await, 403, "forbidden", "authentication", None);
    refused(s.call("member", FETCH, fetch(ABSENT)).await, 404, "record_not_found", "application", None);
    not_sent(
        s.call("member", FETCH, json!({"conversation_id":made.cid,"session_id":made.sid,"selector":{}}))
            .await,
    );
    not_sent(
        s.call("member", FETCH, json!({"conversation_id":made.cid,"session_id":made.sid,"selector":{"uuid":made.uuid,"more":1}}))
            .await,
    );

    // record.redact
    let sources = serde_json::to_value(vec![Source {
        target: Target::Participant {
            participant_id: made.own.clone(),
            membership_epoch: 1,
        },
        mode: Mode::Metadata,
    }])
    .unwrap();
    let redaction = |revision: u64| json!({"conversation_id":made.cid,"session_id":made.sid,"expected_revision":revision,"sources":sources});
    let redact = |id: &str, record: &str, revision: u64| json!({"operation_id":id,"record_id":record,"input":redaction(revision)});
    refused(
        s.call("plain", REDACT, redact("py-redact-plain", &made.uuid, made.revision)).await,
        403,
        "forbidden",
        "authentication",
        Some(("record.redact", "py-redact-plain")),
    );
    // The same refusal on the route itself over plain HTTP.
    let answer = s
        .http_route(
            "plain",
            &format!("/v2/records/{}/mutations", made.uuid),
            json!({"operation_id":"py-redact-plain-http","conversation_id":made.cid,"session_id":made.sid,"uuid":made.uuid,
                "expected_revision":made.revision,"action":{"kind":"redact","sources":sources}}),
        )
        .await;
    as_plain_http(
        s.call("plain", REDACT, redact("py-redact-plain-2", &made.uuid, made.revision)).await,
        answer,
        403,
        "forbidden",
    );
    refused(
        s.call("curator", REDACT, redact("py-redact-unknown", ABSENT, made.revision)).await,
        404,
        "resource_not_found",
        "application",
        Some(("record.redact", "py-redact-unknown")),
    );
    let receipt = s.call("curator", REDACT, redact("py-redact", &made.uuid, made.revision)).await.unwrap();
    assert_eq!(receipt["operation_id"], "py-redact");
    assert_eq!(receipt["uuid"], made.uuid);
    assert_eq!(receipt["action"], "redact");
    assert_eq!(receipt["revision"], made.revision + 1);
    assert_eq!(receipt["remote_deletion"], "not-attempted");
    let again = s.call("curator", REDACT, redact("py-redact", &made.uuid, made.revision)).await.unwrap();
    assert_eq!(again, receipt, "the repeat answers the original receipt");
    refused(
        s.call("curator", REDACT, redact("py-redact", &made.uuid, made.revision + 1)).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("record.redact", "py-redact")),
    );
    let mut short = redact("py-redact-short", &made.uuid, made.revision + 1);
    short["input"].as_object_mut().unwrap().remove("sources");
    not_sent(s.call("curator", REDACT, short).await);
    // The record the server now gives is another one: the participant is gone.
    let second = s.call("member", FETCH, fetch(&made.uuid)).await.unwrap();
    assert_ne!(second["record"]["content_hash"], first["record"]["content_hash"]);
    let body: Value = serde_json::from_str(second["record"]["body"].as_str().unwrap()).unwrap();
    assert!(!body["parties"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p["connect_participant_id"] == made.own));

    // recording.fetch answered with a reference, and record.download.
    enlarge(&s.f, &made);
    let referred = s.call("member", FETCH, fetch(&made.uuid)).await.unwrap();
    assert_eq!(referred["delivery"], "url");
    // What the caller holds shows no address and no handle of the helper.
    let shown = referred["reference"]["shown"].as_str().unwrap();
    assert!(!shown.contains("http") && !shown.contains("ref_") && !shown.contains(made.uuid.as_str()), "{shown}");
    let number = referred["reference"]["reference_number"].clone();
    let bytes = s.call("member", DOWNLOAD, json!({"reference_number":number})).await.unwrap();
    assert_eq!(bytes["media_type"], "application/vcon+json");
    let data = STANDARD.decode(bytes["data"]["bytes"].as_str().unwrap()).unwrap();
    assert!(data.len() > 256 * 1024);
    let body: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(body["uuid"], made.uuid);
    // A reference belongs to the client that fetched it: another client is
    // refused by the package, and so is anything that is no reference.
    not_sent(s.call("outsider", DOWNLOAD, json!({"reference_number":number})).await);
    not_sent(s.call("member", DOWNLOAD, json!({"reference":"ref_00000000000000000000000000000000"})).await);

    // record.delete
    let delete = |id: &str, revision: u64| json!({"operation_id":id,"record_id":made.uuid,
        "input":{"conversation_id":made.cid,"session_id":made.sid,"expected_revision":revision}});
    let current = made.revision + 2;
    // Somebody who took part may remove what is theirs, not the whole record.
    refused(
        s.call("curator", DELETE, delete("py-delete-part", current)).await,
        403,
        "forbidden",
        "authentication",
        Some(("record.delete", "py-delete-part")),
    );
    refused(
        s.call("plain", DELETE, delete("py-delete-plain", current)).await,
        403,
        "forbidden",
        "authentication",
        Some(("record.delete", "py-delete-plain")),
    );
    refused(
        s.call("keeper", DELETE, delete("py-delete-stale", made.revision)).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("record.delete", "py-delete-stale")),
    );
    let deleted = s.call("keeper", DELETE, delete("py-delete", current)).await.unwrap();
    assert_eq!(deleted["action"], "delete");
    assert_eq!(deleted["revision"], current + 1);
    let again = s.call("keeper", DELETE, delete("py-delete", current)).await.unwrap();
    assert_eq!(again, deleted, "the repeat answers the original receipt");
    refused(
        s.call("keeper", DELETE, delete("py-delete", current + 1)).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("record.delete", "py-delete")),
    );
    let mut more = delete("py-delete-more", current + 1);
    more["input"]["sources"] = json!([]);
    not_sent(s.call("keeper", DELETE, more).await);
    // Deleted: the server has no record to give, and the reference is void.
    refused(s.call("member", FETCH, fetch(&made.uuid)).await, 404, "record_not_found", "application", None);
    refused(
        s.call("member", DOWNLOAD, json!({"reference_number":number})).await,
        404,
        "resource_not_found",
        "application",
        None,
    );
    s.finish(&[FETCH, DOWNLOAD, REDACT, DELETE]).await;
}
