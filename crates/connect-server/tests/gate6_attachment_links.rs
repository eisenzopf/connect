//! Current attachment links across native, HTTP, MCP and independent SDKs.
#![allow(clippy::unwrap_used)]
#[path = "support/agent_mcp_fixture.rs"]
mod agent;
#[path = "support/artifact_control.rs"]
mod artifact_control;
#[path = "support/agent_mcp_client.rs"]
mod mcp;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_client::{ArtifactUpload, ClientError, ConnectClient};
use connect_protocol::{messages::*, Operation, Outcome, Response};
use connect_store::Scope;
use serde_json::json;
use sha2::{Digest, Sha256};
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issued_links_upload_once_and_download_only_for_current_message_and_file_recipient() {
    let f = agent::Fixture::start().await;
    let config = f.issue_as_operator(&f.agent, Scope::collaboration(vec!["*".into()]));
    let peer = f.issue_as_operator(&f.peer, Scope::collaboration(vec!["*".into()]));
    let foreign = f.issue_as_operator(&f.foreign, Scope::collaboration(vec!["*".into()]));
    let mut native = ConnectClient::open(config.clone()).await.unwrap();
    let mut control = artifact_control::control(&f.server, &config).await;
    let cid = artifact_control::create(
        &mut control,
        "link-room",
        vec![peer.identity_id.clone(), foreign.identity_id.clone()],
    )
    .await
    .id;
    let participant = native
        .capabilities("connect:agent@local", Some(&cid))
        .await
        .unwrap()
        .participant_id
        .unwrap();
    let audience = MessageAudience::Participants(vec![participant]);
    let artifact = native
        .artifact_begin_with_options(
            "begin",
            &cid,
            ArtifactUpload::new(
                "private.bin",
                "application/octet-stream",
                6,
                hex::encode(Sha256::digest(b"secret")),
            )
            .with_audience(audience.clone()),
        )
        .await
        .unwrap();
    let upload = native
        .artifact_upload_link(&cid, &artifact.id, 300)
        .await
        .unwrap();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = format!("http://{}", f.server.http_address.unwrap());
    sample_http(
        &http,
        &base,
        &config.credential,
        "upload-link",
        Operation::ArtifactUploadLink {
            conversation_id: cid.clone(),
            artifact_id: artifact.id.clone(),
            expires_in: 60,
        },
    )
    .await;
    let response = http
        .put(format!("{base}{}?request_id=chunk&offset=0", upload.path))
        .bearer_auth(&config.credential)
        .body("secret")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let raw: serde_json::Value = response.json().await.unwrap();
    let decoded: Response = serde_json::from_value(raw.clone()).unwrap();
    assert!(matches!(decoded.result.unwrap(),Outcome::Artifact(a) if a.received==6));
    sample_http(
        &http,
        &base,
        &config.credential,
        "upload-chunk",
        Operation::ArtifactLinkAppend {
            request_id: "chunk".into(),
            conversation_id: cid.clone(),
            artifact_id: artifact.id.clone(),
            link: upload.path.clone(),
            offset: 0,
            data: "c2VjcmV0".into(),
        },
    )
    .await;
    sample_http(
        &http,
        &base,
        &config.credential,
        "inspect",
        Operation::ArtifactInspect {
            conversation_id: cid.clone(),
            artifact_id: artifact.id.clone(),
        },
    )
    .await;
    let refreshed = native
        .artifact_upload_link(&cid, &artifact.id, 60)
        .await
        .unwrap();
    assert_eq!(
        native
            .artifact_link_append("chunk", &refreshed, 0, "c2VjcmV0")
            .await
            .unwrap()
            .received,
        6
    );
    let client = mcp::client(f.server.mcp_address.unwrap(), &config.credential).await;
    assert!(
        matches!(mcp::outcome(mcp::operation(&client,&Operation::ArtifactInspect{conversation_id:cid.clone(),artifact_id:artifact.id.clone()}).await),Outcome::Artifact(a) if a.received==6)
    );
    assert!(matches!(
        mcp::outcome(
            mcp::operation(
                &client,
                &Operation::ArtifactUploadLink {
                    conversation_id: cid.clone(),
                    artifact_id: artifact.id.clone(),
                    expires_in: 30
                }
            )
            .await
        ),
        Outcome::ArtifactLink(_)
    ));
    client.cancel().await.unwrap();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .to_path_buf();
    let data=json!({"base":base,"token":config.credential,"cid":cid,"artifact":artifact.id,"peer_token":peer.credential,"foreign_token":foreign.credential}).to_string();
    tokio::task::spawn_blocking(move || {
        for (program, script) in [
            ("node", "sdk/tests/attachment_links_probe.mjs"),
            ("python3", "sdk/tests/attachment_links_probe.py"),
        ] {
            let result = std::process::Command::new(program)
                .current_dir(&root)
                .env("PYTHONPATH", root.join("sdk/python"))
                .arg(script)
                .arg(&data)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "SDK probe: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&result.stdout).unwrap(),
                json!({"passed":true})
            );
        }
    })
    .await
    .unwrap();
    native
        .artifact_finish("finish", &cid, &artifact.id)
        .await
        .unwrap();
    let mut draft = MessageDraft::text(audience, "private attachment");
    draft.attachments.push(AttachmentRef {
        id: artifact.id.clone(),
        content_type: artifact.media_type.clone(),
        size_bytes: artifact.size,
    });
    let message = control
        .send_message("send-file", &cid, "attachment-message", draft)
        .await
        .unwrap();
    let mut recipient = ConnectClient::open(peer.clone()).await.unwrap();
    let link = recipient
        .artifact_download_link(&cid, &artifact.id, &message.message_id, 60)
        .await
        .unwrap();
    sample_http(
        &http,
        &base,
        &peer.credential,
        "download-link",
        Operation::ArtifactDownloadLink {
            conversation_id: cid.clone(),
            artifact_id: artifact.id.clone(),
            message_id: message.message_id.clone(),
            expires_in: 60,
        },
    )
    .await;
    sample_http(
        &http,
        &base,
        &peer.credential,
        "download-chunk",
        Operation::ArtifactLinkGet {
            conversation_id: cid.clone(),
            artifact_id: artifact.id.clone(),
            link: link.path.clone(),
            offset: 0,
            limit: 32768,
        },
    )
    .await;
    let query = "?offset=0&limit=32768";
    let response = http
        .get(format!("{base}{}{query}", link.path))
        .bearer_auth(&peer.credential)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    assert_eq!(response.bytes().await.unwrap().as_ref(), b"secret");
    assert_eq!(
        recipient
            .artifact_link_get(&link, 0, 32768)
            .await
            .unwrap()
            .data,
        "c2VjcmV0"
    );
    for token in [&config.credential, &foreign.credential] {
        assert_eq!(
            http.get(format!("{base}{}{query}", link.path))
                .bearer_auth(token)
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
    }
    assert_eq!(
        http.get(format!("{base}{}{query}", link.path))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let client = mcp::client(f.server.mcp_address.unwrap(), &peer.credential).await;
    let op = Operation::ArtifactDownloadLink {
        conversation_id: cid.clone(),
        artifact_id: artifact.id.clone(),
        message_id: message.message_id.clone(),
        expires_in: 60,
    };
    let Outcome::ArtifactLink(mcp_link) = mcp::outcome(mcp::operation(&client, &op).await) else {
        panic!()
    };
    assert!(
        matches!(mcp::outcome(mcp::operation(&client,&Operation::ArtifactLinkGet{conversation_id:cid.clone(),artifact_id:artifact.id.clone(),link:mcp_link.path,offset:0,limit:32768}).await),Outcome::ArtifactChunk(chunk) if chunk.data=="c2VjcmV0")
    );
    client.cancel().await.unwrap();
    native
        .artifact_delete("delete", &cid, &artifact.id)
        .await
        .unwrap();
    assert_eq!(
        http.get(format!("{base}{}{query}", link.path))
            .bearer_auth(&peer.credential)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    native.close().await;
    recipient.close().await;
    f.close().await;
}

async fn sample_http(
    http: &reqwest::Client,
    base: &str,
    token: &str,
    name: &str,
    operation: Operation,
) {
    let response = http
        .post(format!("{base}/v1/operations"))
        .bearer_auth(token)
        .json(&operation)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.unwrap();
    let decoded: Response = serde_json::from_value(body.clone()).unwrap();
    assert!(decoded.result.is_ok());
    if let Some(directory) = std::env::var_os("CONNECT_GATE6_ATTACHMENT_SAMPLES") {
        let dir = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(format!("{name}.json")),
            serde_json::to_vec_pretty(&json!({"request":operation,"response":body})).unwrap(),
        )
        .unwrap();
    }
}

/// Three server verification windows, so a verifier can stop with bytes unread.
const WINDOW: usize = 32_768;

struct Uploads {
    f: agent::Fixture,
    owner: ConnectClient,
    reader: ConnectClient,
    http: reqwest::Client,
    base: String,
    /// Who uploads, and who else is in the room.
    uploader: connect_client::ClientConfig,
    peer: connect_client::ClientConfig,
    cid: String,
}

impl Uploads {
    async fn start() -> Self {
        let f = agent::Fixture::start().await;
        let scope = || Scope::collaboration(vec!["*".into()]);
        let config = f.issue_as_operator(&f.agent, scope());
        let peer = f.issue_as_operator(&f.peer, scope());
        let mut control = artifact_control::control(&f.server, &config).await;
        let cid =
            artifact_control::create(&mut control, "upload-room", vec![peer.identity_id.clone()])
                .await
                .id;
        Self {
            owner: ConnectClient::open(config.clone()).await.unwrap(),
            reader: ConnectClient::open(peer.clone()).await.unwrap(),
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
            base: format!("http://{}", f.server.http_address.unwrap()),
            uploader: config,
            peer,
            cid,
            f,
        }
    }

    async fn begin(&mut self, id: &str, bytes: &[u8], sha256: String) -> String {
        self.owner
            .artifact_begin_with_options(
                id,
                &self.cid,
                ArtifactUpload::new(
                    "upload.bin",
                    "application/octet-stream",
                    bytes.len() as u64,
                    sha256,
                ),
            )
            .await
            .unwrap()
            .id
    }

    async fn direct(
        &mut self,
        id: &str,
        artifact: &str,
        offset: u64,
        bytes: &[u8],
    ) -> connect_client::Result<connect_protocol::Artifact> {
        let (owner, cid) = (&mut self.owner, &self.cid);
        let data = STANDARD.encode(bytes);
        patient(async || {
            owner
                .artifact_append(id, cid, artifact, offset, &data)
                .await
        })
        .await
    }

    /// The link route returns the same result envelope with its HTTP status.
    async fn linked(
        &self,
        id: &str,
        path: &str,
        offset: u64,
        bytes: &[u8],
    ) -> (u16, connect_protocol::Result<Outcome>) {
        // Like `patient`: a verification slot in use is not an answer yet.
        let until = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let response = self
                .http
                .put(format!(
                    "{}{path}?request_id={id}&offset={offset}",
                    self.base
                ))
                .bearer_auth(&self.uploader.credential)
                .body(bytes.to_vec())
                .send()
                .await
                .unwrap();
            let status = response.status().as_u16();
            let result = response.json::<Response>().await.unwrap().result;
            if matches!(&result, Err(e) if e.code == "capacity-exceeded")
                && tokio::time::Instant::now() < until
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                continue;
            }
            return (status, result);
        }
    }

    async fn state(&mut self, artifact: &str) -> (String, u64) {
        let current = self
            .owner
            .artifact_inspect(&self.cid, artifact)
            .await
            .unwrap();
        (current.state, current.received)
    }

    /// What another member of the room can read: all bytes, or the refusal.
    async fn read(&mut self, artifact: &str) -> std::result::Result<Vec<u8>, String> {
        let mut all = Vec::new();
        loop {
            let chunk = self
                .reader
                .artifact_get(&self.cid, artifact, all.len() as u64, WINDOW as u32)
                .await
                .map_err(code)?;
            all.extend(STANDARD.decode(chunk.data).unwrap());
            if chunk.eof {
                return Ok(all);
            }
        }
    }

    async fn close(self) {
        self.owner.close().await;
        self.reader.close().await;
        self.f.close().await;
    }
}

/// The last request may still hold the only verification place for a moment.
/// The server then asks for the original request again.
async fn patient<T>(
    mut request: impl AsyncFnMut() -> connect_client::Result<T>,
) -> connect_client::Result<T> {
    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match request().await {
            Err(ClientError::Application(e))
                if e.code == "capacity-exceeded" && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            result => return result,
        }
    }
}

fn code(error: ClientError) -> String {
    let ClientError::Application(problem) = error else {
        panic!("expected a server refusal, got {error:?}")
    };
    problem.code
}

/// ALIGN-024. The server hashes an upload outside its database. Withdrawing the
/// upload while that work is running must win, and a digest that does not
/// match the bytes is never published. Neither is published by a retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_withdrawn_or_wrongly_described_upload_is_never_published() {
    let mut u = Uploads::start().await;
    let bytes: Vec<u8> = (0..2 * WINDOW + 113).map(|i| (i % 241) as u8).collect();
    let digest = hex::encode(Sha256::digest(&bytes));
    let mut files = Vec::new();
    for (name, sha256) in [
        ("withdrawn", digest.clone()),
        ("wrong", "f".repeat(64)),
        ("kept", digest),
    ] {
        let id = u.begin(name, &bytes, sha256).await;
        for (index, part) in bytes.chunks(WINDOW).enumerate() {
            let offset = (index * WINDOW) as u64;
            u.direct(&format!("{name}-{index}"), &id, offset, part)
                .await
                .unwrap();
        }
        files.push(id);
    }
    let [withdrawn, wrong, kept] = files.try_into().unwrap();

    // Stop the verifiers of two uploads after their first window.
    let (entered, mut reached) = tokio::sync::mpsc::unbounded_channel();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = std::sync::Mutex::new(held);
    let watched = [withdrawn.clone(), kept.clone()];
    let store = u.f.server.store.clone();
    store
        .set_artifact_verification_hook_for_test(Some(std::sync::Arc::new(move |id| {
            if watched.iter().any(|v| v == id) {
                entered.send(id.to_owned()).unwrap();
                held.lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(9))
                    .expect("the held verification was never released");
            }
        })))
        .unwrap();
    // `kept` takes the same path without a withdrawal. It shows that the
    // withdrawal, and not the interruption, is what prevents publication.
    for (artifact, withdraw) in [(&withdrawn, true), (&kept, false)] {
        let mut finishing = ConnectClient::open(u.uploader.clone()).await.unwrap();
        let (cid, id) = (u.cid.clone(), artifact.clone());
        let finish = tokio::spawn(async move {
            let request = format!("finish-{id}");
            let result = finishing.artifact_finish(&request, &cid, &id).await;
            finishing.close().await;
            result
        });
        let at = tokio::time::timeout(std::time::Duration::from_secs(5), reached.recv())
            .await
            .expect("verification did not start");
        assert_eq!(at.as_ref(), Some(artifact));
        assert_eq!(u.state(artifact).await.0, "uploading");
        if withdraw {
            let deleted = u
                .owner
                .artifact_delete("withdraw", &u.cid, artifact)
                .await
                .unwrap();
            assert_eq!(deleted.state, "deleted");
        }
        assert!(!finish.is_finished());
        release.send(()).unwrap();
        let result = finish.await.unwrap();
        if withdraw {
            assert_eq!(code(result.unwrap_err()), "forbidden");
        } else {
            assert_eq!(result.unwrap().state, "ready");
        }
    }
    store.set_artifact_verification_hook_for_test(None).unwrap();

    let finish_wrong = u
        .owner
        .artifact_finish("finish-wrong", &u.cid, &wrong)
        .await
        .unwrap_err();
    let refused = code(finish_wrong);
    assert_eq!(refused, "digest-mismatch");
    for restart in [false, true] {
        if restart {
            u.owner.close().await;
            u.reader.close().await;
            u.f = u.f.restart().await;
            u.uploader.endpoint = u.f.agent.endpoint;
            u.peer.endpoint = u.f.peer.endpoint;
            u.owner = ConnectClient::open(u.uploader.clone()).await.unwrap();
            u.reader = ConnectClient::open(u.peer.clone()).await.unwrap();
        }
        // The withdrawn upload is gone for its owner too. The wrong one is
        // refused for the same reason as before.
        let replay = u
            .owner
            .artifact_finish(&format!("finish-{withdrawn}"), &u.cid, &withdrawn)
            .await;
        assert_eq!(code(replay.unwrap_err()), "forbidden");
        let replay = u
            .owner
            .artifact_finish("finish-wrong", &u.cid, &wrong)
            .await;
        assert_eq!(code(replay.unwrap_err()), refused);
        for hidden in [&withdrawn, &wrong] {
            assert!(u.read(hidden).await.is_err(), "unpublished bytes were read");
        }
        assert_eq!(u.read(&kept).await.unwrap(), bytes);
        assert_ne!(u.state(&wrong).await.0, "ready");
    }
    u.close().await;
}

/// ALIGN-025. A chunk has one identity on both upload routes. A retry on the other
/// route returns the original progress. Changed or stale bytes are refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_direct_and_the_link_route_share_each_chunk() {
    let mut u = Uploads::start().await;
    let whole = b"first-second-third";
    let (first, second, third) = (&whole[..6], &whole[6..13], &whole[13..]);
    let digest = hex::encode(Sha256::digest(whole));
    let id = u.begin("begin", whole, digest).await;
    let link = u
        .owner
        .artifact_upload_link(&u.cid, &id, 300)
        .await
        .unwrap()
        .path;
    let progress = |(status, result): (u16, connect_protocol::Result<Outcome>)| {
        assert_eq!(status, 200);
        let Outcome::Artifact(artifact) = result.unwrap() else {
            panic!("expected upload progress")
        };
        artifact
    };

    // Direct first, then the same chunk through the link, and the reverse.
    let original = u.direct("one", &id, 0, first).await.unwrap();
    assert_eq!(original.received, 6);
    assert_eq!(progress(u.linked("one", &link, 0, first).await), original);
    let next = progress(u.linked("two", &link, 6, second).await);
    assert_eq!(next.received, 13);
    assert_eq!(u.direct("two", &id, 6, second).await.unwrap(), next);
    // An older chunk still answers with its own progress, not the newest.
    assert_eq!(progress(u.linked("one", &link, 0, first).await), original);

    // Changed bytes under the old name, and other bytes at an old offset.
    for (name, bytes) in [
        ("one", b"FIRST-"),
        ("other", b"FIRST-"),
        ("other", b"first-"),
    ] {
        let (status, result) = u.linked(name, &link, 0, bytes).await;
        assert_eq!(
            (status, result.unwrap_err().code.as_str()),
            (400, "conflict")
        );
        let refused = u.direct(name, &id, 0, bytes).await.unwrap_err();
        assert_eq!(code(refused), "conflict");
        assert_eq!(u.state(&id).await, ("uploading".into(), 13));
    }

    // Both routes at once still store the chunk once.
    let mut racing = ConnectClient::open(u.uploader.clone()).await.unwrap();
    let data = STANDARD.encode(third);
    let (direct, linked) = tokio::join!(
        patient(async || racing
            .artifact_append("three", &u.cid, &id, 13, &data)
            .await),
        u.linked("three", &link, 13, third),
    );
    racing.close().await;
    let direct = direct.unwrap();
    assert_eq!(progress(linked), direct);
    assert_eq!(direct.received, whole.len() as u64);

    let ready = u
        .owner
        .artifact_finish("finish", &u.cid, &id)
        .await
        .unwrap();
    assert_eq!(ready.state, "ready");
    assert_eq!(u.read(&id).await.unwrap(), whole);
    // A late upload cannot touch the published file.
    let (_, late) = u.linked("late", &link, 13, third).await;
    assert!(late.is_err());
    assert_eq!(u.read(&id).await.unwrap(), whole);
    u.close().await;
}
