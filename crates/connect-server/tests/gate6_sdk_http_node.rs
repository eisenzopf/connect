//! The installed Node package's named functions for the application HTTP
//! operations, against a real server. The consumer compares every function
//! with the same operation sent over plain HTTP; this program starts the
//! server, makes the three callers and checks which functions were proven.
#![recursion_limit = "256"]
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalClientConfig,
    sdk,
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::{canonical_init, init},
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_protocol::{Operation, Outcome};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn port() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}
struct Fixture {
    _temp: tempfile::TempDir,
    state: PathBuf,
    server: RunningCanonicalServer,
}
impl Fixture {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("state");
        canonical_init::initialize_with_http(
            &state,
            true,
            "127.0.0.1:0".parse().unwrap(),
            Some(port()),
        )
        .unwrap();
        let server = RunningCanonicalServer::start(
            CanonicalServerConfig::load(&state.join("server.toml")).unwrap(),
        )
        .await
        .unwrap();
        Self {
            _temp: temp,
            state,
            server,
        }
    }
    fn control(&self, name: &str) -> CanonicalClientConfig {
        let mut control =
            CanonicalClientConfig::load(&self.state.join(format!("{name}.toml"))).unwrap();
        control.endpoint = self.server.address;
        control
    }
    /// One caller: the signed configuration with its application part, and
    /// what a plain HTTP request of the same caller needs.
    fn caller(&self, file: &str, control: CanonicalClientConfig, application: bool) -> Value {
        let http = ApplicationClientConfig {
            endpoint: self.server.http_address.unwrap(),
            credential: control.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 10_000,
        };
        let config = sdk::ClientConfig {
            application: application.then(|| http.clone()),
            tenant_id: "tnt_default".parse().unwrap(),
            native_video_feedback: false,
            control,
        };
        let path = self.state.join(format!("{file}.sdk.toml"));
        init::private_write(&path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
        json!({"config": path, "http": format!("http://{}", http.endpoint),
            "credential": http.credential, "identity": config.control.identity_id})
    }
    /// The second person's own key under a credential that may do nothing
    /// these functions need.
    async fn narrow(&self) -> CanonicalClientConfig {
        let scope = connect_store::Scope {
            operations: vec!["session.cancel".into()],
            recipients: vec![],
        };
        self.issued("agent", scope, "sdk-http-narrow-credential").await
    }
    /// The first person's own key under a credential with the named rights
    /// of collaboration (inviting, sharing history).
    async fn manager(&self) -> CanonicalClientConfig {
        let scope = connect_store::Scope::collaboration(vec!["*".into()]);
        self.issued("reviews", scope, "sdk-http-manager-credential").await
    }
    /// A person's own key under a further credential of the given scope.
    async fn issued(
        &self,
        name: &str,
        scope: connect_store::Scope,
        operation: &str,
    ) -> CanonicalClientConfig {
        use base64::Engine;
        use connect_protocol::provisioning::ProvisioningCommand;
        let mut control = self.control(name);
        let store = &self.server.store;
        let person = store.authenticate(&control.credential).unwrap();
        let issued = store
            .issue(
                &person.identity_id,
                scope,
                person.expires_at,
            )
            .unwrap();
        let key = store
            .resolve_identity_signing_key(
                &control.identity_id,
                &store.installation_id().unwrap(),
                &control.signing_key_id,
                &control.signing_algorithm,
            )
            .unwrap();
        ApplicationClient::open(
            ApplicationClientConfig::load(&self.state.join("operator.application.toml")).unwrap(),
        )
        .await
        .unwrap()
        .provision(ProvisioningCommand::SigningKey {
            operation_id: operation.into(),
            identity_id: control.identity_id.clone(),
            credential_id: issued.id,
            device_id: control.device_id.clone(),
            key_id: control.signing_key_id.clone(),
            algorithm: key.algorithm,
            public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key.public_key),
            not_before: key.not_before,
            expires_at: key.expires_at,
            expected_revision: Some(0),
        })
        .await
        .unwrap();
        control.credential = issued.token;
        control
    }
}
fn consumer() -> PathBuf {
    let script =
        PathBuf::from(std::env::var_os("CONNECT_GATE6_NODE_APPLICATION_CONSUMER").unwrap())
            .canonicalize()
            .unwrap();
    let local = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.local");
    assert!(script.starts_with(local.canonicalize().unwrap()));
    script
}
/// Run one group in the installed consumer. It answers with the functions it
/// proved, and this program knows which functions the group has.
async fn group(name: &str, functions: &[&str]) {
    let script = consumer();
    let project = script.parent().unwrap();
    let f = Fixture::new().await;
    let narrow = f.narrow().await;
    let manager = f.manager().await;
    let spec = f.state.join("sdk-http-spec.json");
    init::private_write(
        &spec,
        &serde_json::to_vec(&json!({
            "project": project, "executable": env!("CARGO_BIN_EXE_connect"), "group": name,
            "owner": f.caller("owner", f.control("reviews"), true),
            "operator": f.caller("operator", f.control("operator"), true),
            "peer": f.caller("peer", f.control("agent"), true),
            "narrow": f.caller("narrow", narrow, true),
            "manager": f.caller("manager", manager.clone(), true),
            "bare": f.caller("bare", f.control("reviews"), false),
        }))
        .unwrap(),
    )
    .unwrap();
    let stderr = project.join(format!("node-application-{name}.stderr"));
    let mut child = tokio::process::Command::new(
        std::env::var_os("CONNECT_GATE6_NODE").unwrap_or_else(|| "node".into()),
    )
    .arg(&script)
    .arg(&spec)
    .current_dir(project)
    .kill_on_drop(true)
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::from(std::fs::File::create(&stderr).unwrap()))
    .spawn()
    .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut proven = Vec::new();
    let finished = tokio::time::timeout(Duration::from_secs(150), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            let value: Value = serde_json::from_str(&line).unwrap();
            if let Some(function) = value["proven"].as_str() {
                proven.push(function.to_owned());
            } else {
                return value;
            }
        }
        json!({"failed": "the consumer ended without a result"})
    })
    .await
    .expect("the consumer finished in time");
    let status = child.wait().await.unwrap();
    let report = std::fs::read_to_string(&stderr).unwrap_or_default();
    assert_eq!(
        finished,
        json!({"group": name, "done": true}),
        "consumer: {report}"
    );
    assert!(status.success(), "consumer: {report}");
    assert_eq!(proven, functions, "functions proven for {name}");
    secrets_stay_out(&report, &f.state);
    f.server.shutdown().await.unwrap();
}
/// Nothing the consumer or its helpers wrote names a sign-in.
fn secrets_stay_out(report: &str, state: &Path) {
    for name in ["reviews", "agent", "operator"] {
        let control = CanonicalClientConfig::load(&state.join(format!("{name}.toml"))).unwrap();
        assert!(!report.contains(&control.credential));
    }
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_files_functions_match_http() {
    group(
        "files",
        &[
        "Conversation.files.begin", "Conversation.files.append", "Conversation.files.upload",
        "Conversation.files.inspect", "Conversation.files.issueUploadLink",
        "Conversation.files.appendByLink", "Conversation.files.uploadByLink",
        "Conversation.files.finish", "Conversation.files.read", "Conversation.files.download",
        "Conversation.files.issueDownloadLink", "Conversation.files.readByLink",
        "Conversation.files.downloadByLink", "Conversation.files.delete",
    ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_contacts_functions_match_http() {
    group(
        "contacts",
        &[
        "Client.contacts.startPairing", "Client.contacts.completePairing",
        "Client.contacts.state", "Client.contacts.revokePairing",
    ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_tasks_functions_match_http() {
    group(
        "tasks",
        &["Client.tasks.command"],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_context_functions_match_http() {
    group(
        "context",
        &[
        "Conversation.context.view", "Conversation.context.deliveries",
    ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_inbox_functions_match_http() {
    group(
        "inbox",
        &["Client.inbox.read"],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_availability_functions_match_http() {
    group(
        "availability",
        &[
        "Client.availability.set", "Client.availability.get",
    ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_receipts_functions_match_http() {
    group(
        "receipts",
        &[
            "Conversation.reportDelivered",
            "Conversation.receiptPreferences.set",
            "Conversation.receiptPreferences.get",
        ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_conversations_functions_match_http() {
    group(
        "conversations",
        &[
            "Client.conversations.list",
        ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_membership_functions_match_http() {
    group(
        "membership",
        &[
            "Conversation.membership.snapshot",
            "Conversation.membership.invite",
            "Client.membershipInvitations",
            "Conversation.membership.decline",
            "Conversation.membership.cancelInvitation",
            "Conversation.membership.join",
            "Conversation.membership.shareHistory",
            "Conversation.membership.revokeHistoryShare",
            "Conversation.membership.leave",
        ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_directory_functions_match_http() {
    group(
        "directory",
        &[
            "Client.resolve",
            "Client.capabilitiesOf",
            "Client.browserBinding (refusal only: browser voice is not configured on this server)",
            "Client.health",
            "Conversation.providerStatus",
            "Participant.route",
            "Session.observations",
        ],
    )
    .await;
}

async fn file(client: &mut ApplicationClient, operation: Operation) -> connect_protocol::Artifact {
    let Outcome::Artifact(value) = client.execute(operation.try_into().unwrap()).await.unwrap()
    else {
        panic!("unexpected file answer");
    };
    value
}
/// Begin a file and send its bytes in `pieces` parts; the finish is left to the caller.
async fn begun(
    client: &mut ApplicationClient,
    cid: &str,
    name: &str,
    bytes: &[u8],
    pieces: usize,
) -> String {
    let start = file(
        client,
        Operation::ArtifactBegin {
            request_id: format!("{name}-begin"),
            conversation_id: cid.into(),
            name: format!("{name}.bin"),
            media_type: "application/octet-stream".into(),
            size: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            to: connect_protocol::messages::MessageAudience::all(),
            expires_at: None,
        },
    )
    .await;
    for (i, piece) in bytes.chunks(bytes.len() / pieces).enumerate() {
        let offset = (i * (bytes.len() / pieces)) as u64;
        let appended = file(
            client,
            Operation::ArtifactAppend {
                request_id: format!("{name}-append-{i}"),
                conversation_id: cid.into(),
                artifact_id: start.id.clone(),
                offset,
                data: STANDARD.encode(piece),
            },
        )
        .await;
        assert_eq!(appended.received, offset + piece.len() as u64);
    }
    start.id
}
fn finish(cid: &str, name: &str, id: &str) -> Operation {
    Operation::ArtifactFinish {
        request_id: format!("{name}-finish"),
        conversation_id: cid.into(),
        artifact_id: id.into(),
    }
}
/// The server checks one file at a time. While this program holds the check
/// of file B, one `files.read` of file A must be refused with the server's
/// public problem, and the same call after the release must answer the bytes.
/// The function never repeats: each call of the consumer is one line here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_file_read_is_refused_while_a_file_check_is_held() {
    let script = consumer();
    let project = script.parent().unwrap();
    let f = Fixture::new().await;
    let narrow = f.narrow().await;
    let manager = f.manager().await;
    let spec = f.state.join("sdk-http-spec.json");
    let owner = f.caller("owner", f.control("reviews"), true);
    init::private_write(
        &spec,
        &serde_json::to_vec(&json!({
            "project": project, "executable": env!("CARGO_BIN_EXE_connect"), "group": "held",
            "owner": owner,
            "peer": f.caller("peer", f.control("agent"), true),
            "narrow": f.caller("narrow", narrow, true),
            "manager": f.caller("manager", manager.clone(), true),
            "bare": f.caller("bare", f.control("reviews"), false),
        }))
        .unwrap(),
    )
    .unwrap();
    let stderr = project.join("node-application-held.stderr");
    let mut child = tokio::process::Command::new(
        std::env::var_os("CONNECT_GATE6_NODE").unwrap_or_else(|| "node".into()),
    )
    .arg(&script)
    .arg(&spec)
    .current_dir(project)
    .kill_on_drop(true)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::from(std::fs::File::create(&stderr).unwrap()))
    .spawn()
    .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let report = || std::fs::read_to_string(&stderr).unwrap_or_default();
    let mut next = async || -> Value {
        let line = tokio::time::timeout(Duration::from_secs(60), lines.next_line())
            .await
            .expect("the consumer answered in time")
            .unwrap()
            .unwrap_or_else(|| panic!("the consumer ended: {}", report()));
        serde_json::from_str(&line).unwrap()
    };
    // The consumer opens the conversation; the files are made here.
    let room = next().await;
    let cid = room["room"]
        .as_str()
        .unwrap_or_else(|| panic!("{room}: {}", report()));
    let mut files = ApplicationClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: f.control("reviews").credential,
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: 60_000,
    })
    .await
    .unwrap();
    let a_bytes = b"the file that is read while another is checked";
    let a = begun(&mut files, cid, "held-a", a_bytes, 1).await;
    assert_eq!(
        file(&mut files, finish(cid, "held-a", &a)).await.state,
        "ready"
    );
    let b = begun(&mut files, cid, "held-b", &[0x35; 16_384], 2).await;
    let watched = b.clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    f.server
        .store
        .set_artifact_verification_hook_for_test(Some(Arc::new(move |id| {
            if id == watched {
                if let Some(entered) = entered.lock().unwrap().take() {
                    entered.send(()).unwrap();
                    held.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(60))
                        .expect("the held file check must be released");
                }
            }
        })))
        .unwrap();
    let finishing = {
        let operation = finish(cid, "held-b", &b);
        tokio::spawn(async move { file(&mut files, operation).await })
    };
    tokio::time::timeout(Duration::from_secs(20), waiting)
        .await
        .expect("the file check was never held")
        .unwrap();
    // One call while the check is held.
    input
        .write_all(format!("{}\n", json!({"file": a})).as_bytes())
        .await
        .unwrap();
    let refused = next().await;
    assert_eq!(
        refused,
        json!({"refused": {
            "kind": "application", "certainty": "read-only",
            "problem": {"code": 429, "category": "capacity", "reason": "capacity_exceeded"},
            "http": "capacity-exceeded",
        }}),
        "consumer: {}",
        report()
    );
    assert!(!finishing.is_finished());
    release.send(()).unwrap();
    assert_eq!(
        finishing.await.unwrap().state,
        "ready"
    );
    f.server
        .store
        .set_artifact_verification_hook_for_test(None)
        .unwrap();
    // The same call again, made by the caller.
    input.write_all(b"{}\n").await.unwrap();
    let read = next().await;
    assert_eq!(
        read,
        json!({"read": STANDARD.encode(&a_bytes[..12]), "offset": 0}),
        "consumer: {}",
        report()
    );
    assert_eq!(next().await, json!({"group": "held", "done": true}));
    assert!(child.wait().await.unwrap().success());
    secrets_stay_out(&report(), &f.state);
    let _ = owner;
    f.server.shutdown().await.unwrap();
}
