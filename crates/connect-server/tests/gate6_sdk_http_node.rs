//! The installed Node package's named functions for the application HTTP
//! operations, against a real server. The consumer compares every function
//! with the same operation sent over plain HTTP; this program starts the
//! server, makes the three callers and checks which functions were proven.
#![recursion_limit = "256"]
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalClientConfig,
    sdk,
};
use connect_protocol::{Operation, Outcome};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::{canonical_init, init},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[path = "support/copied_calls.rs"]
mod copied_calls;

fn port() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}
struct Fixture {
    _temp: tempfile::TempDir,
    state: PathBuf,
    config: CanonicalServerConfig,
    server: RunningCanonicalServer,
}
impl Fixture {
    async fn new() -> Self {
        Self::with(|_| {}).await
    }
    /// A server whose configuration `edit` changed before its start.
    async fn with(edit: impl FnOnce(&mut CanonicalServerConfig)) -> Self {
        let (temp, state) = Self::installation();
        Self::started(temp, state, edit).await
    }
    /// A new installation on which no server runs yet.
    fn installation() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("state");
        canonical_init::initialize_with_http(
            &state,
            true,
            "127.0.0.1:0".parse().unwrap(),
            Some(port()),
        )
        .unwrap();
        (temp, state)
    }
    async fn started(
        temp: tempfile::TempDir,
        state: PathBuf,
        edit: impl FnOnce(&mut CanonicalServerConfig),
    ) -> Self {
        let mut config = CanonicalServerConfig::load(&state.join("server.toml")).unwrap();
        edit(&mut config);
        let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
        Self {
            _temp: temp,
            state,
            config,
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
        self.issued("agent", scope, "sdk-http-narrow-credential")
            .await
    }
    /// The first person's own key under a credential with every right of
    /// the installation, for decisions about calls.
    async fn trusted(&self) -> CanonicalClientConfig {
        self.issued(
            "reviews",
            connect_store::Scope::operator(),
            "sdk-http-trusted-credential",
        )
        .await
    }
    /// The first person's own key under a credential with the named rights
    /// of collaboration (inviting, sharing history).
    async fn manager(&self) -> CanonicalClientConfig {
        let scope = connect_store::Scope::collaboration(vec!["*".into()]);
        self.issued("reviews", scope, "sdk-http-manager-credential")
            .await
    }
    /// A further device of a person with its own key and a credential of the
    /// given scope, enrolled as the product enrolls one: endpoint,
    /// verification, signing key.
    async fn issued(
        &self,
        name: &str,
        scope: connect_store::Scope,
        operation: &str,
    ) -> CanonicalClientConfig {
        use base64::Engine;
        use connect_protocol::provisioning::{
            DeviceSpec, EndpointTransport, ProvisioningCommand, ProvisioningOutcome,
            SigningAlgorithm,
        };
        let mut control = self.control(name);
        let store = &self.server.store;
        let admin = store
            .authenticate(&self.control("operator").credential)
            .unwrap()
            .credential_id;
        let person = store.authenticate(&control.credential).unwrap();
        let issued = store
            .issue(&person.identity_id, scope, person.expires_at)
            .unwrap();
        control.device_id = format!("{operation}-device");
        control.signing_key_id = format!("{operation}-key");
        control.signing_private_key = self.state.join(format!("{operation}.der"));
        let es256 = control.signing_algorithm == "ES256";
        let pair = rcgen::KeyPair::generate_for(if es256 {
            &rcgen::PKCS_ECDSA_P256_SHA256
        } else {
            &rcgen::PKCS_ED25519
        })
        .unwrap();
        init::private_write(&control.signing_private_key, &pair.serialize_der()).unwrap();
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Endpoint {
                    operation_id: format!("{operation}-endpoint"),
                    identity_id: person.identity_id.clone(),
                    device: DeviceSpec {
                        id: control.device_id.clone(),
                        kind: control.device_kind.clone(),
                        platform: control.device_platform.clone(),
                    },
                    transport: EndpointTransport::Quic,
                    address: format!(
                        "quic://localhost:{}/{operation}",
                        self.server.address.port()
                    ),
                    capabilities: vec!["data".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!("expected an endpoint")
        };
        store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: format!("{operation}-verify"),
                    endpoint_id,
                    expected_revision: 0,
                    evidence_ref: "local-designated-native-test".into(),
                },
            )
            .unwrap();
        store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("{operation}-enroll"),
                    identity_id: person.identity_id.clone(),
                    credential_id: issued.id,
                    device_id: control.device_id.clone(),
                    key_id: control.signing_key_id.clone(),
                    algorithm: if es256 {
                        SigningAlgorithm::ES256
                    } else {
                        SigningAlgorithm::EdDSA
                    },
                    public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD
                        .encode(pair.public_key_raw()),
                    not_before: chrono::Utc::now().timestamp() - 1,
                    expires_at: person.expires_at,
                    expected_revision: None,
                },
            )
            .unwrap();
        control.credential = issued.token;
        control
    }
}
/// The one fault this program can plant, for showing that it turns red:
/// `CONNECT_GATE6_NODE_PLANT_FAULT=availability-get-as-resolve` makes a copy
/// of the installed consumer project beside it, lets `Client.availability.get`
/// in the copy's package send the operation `resolve`, and runs against the
/// copy. `node_sdk_availability_functions_match_http` must then fail. The
/// package and the installed project are not touched; a counting run must
/// refuse to start while the switch is set.
const PLANT_FAULT: &str = "CONNECT_GATE6_NODE_PLANT_FAULT";
fn consumer() -> PathBuf {
    let script =
        PathBuf::from(std::env::var_os("CONNECT_GATE6_NODE_APPLICATION_CONSUMER").unwrap())
            .canonicalize()
            .unwrap();
    let local = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.local");
    assert!(script.starts_with(local.canonicalize().unwrap()));
    let Some(fault) = std::env::var_os(PLANT_FAULT) else {
        return script;
    };
    assert_eq!(
        fault, "availability-get-as-resolve",
        "the only fault this program plants"
    );
    let project = script.parent().unwrap();
    let copy = project.with_file_name(format!(
        "{}-planted-fault-{}",
        project.file_name().unwrap().to_str().unwrap(),
        uuid::Uuid::new_v4().simple()
    ));
    assert!(std::process::Command::new("cp")
        .arg("-a")
        .arg(project)
        .arg(&copy)
        .status()
        .unwrap()
        .success());
    let functions = copy.join("node_modules/@rudeless/connect/dist/application_functions.js");
    let source = std::fs::read_to_string(&functions).unwrap();
    let (right, wrong) = ("op: \"availability_get\"", "op: \"resolve\"");
    assert_eq!(source.matches(right).count(), 1, "the place of the fault");
    std::fs::write(&functions, source.replacen(right, wrong, 1)).unwrap();
    eprintln!("PLANTED FAULT {fault:?} in {}", functions.display());
    copy.join(script.file_name().unwrap())
}
/// The installed consumer running one group against this program's server.
struct Consumer {
    f: Fixture,
    name: String,
    child: tokio::process::Child,
    input: tokio::process::ChildStdin,
    lines: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    stderr: PathBuf,
    proven: Vec<String>,
    /// A last line already read by a test that answered the consumer's questions.
    ended: Option<Value>,
}
impl Consumer {
    async fn start(name: &str) -> Self {
        Self::start_on(name, Fixture::new().await).await
    }
    /// The consumer against a server the test prepared.
    async fn start_on(name: &str, f: Fixture) -> Self {
        let script = consumer();
        let project = script.parent().unwrap();
        let narrow = f.narrow().await;
        let manager = f.manager().await;
        let trusted = f.trusted().await;
        let developer = f
            .issued(
                "reviews",
                connect_server::cli::credentials::with_task_management(
                    connect_store::Scope::messaging(vec![f.control("agent").identity_id]),
                ),
                "sdk-http-developer-credential",
            )
            .await;
        // The first person with the release operations alone.
        let releaser = f
            .issued(
                "reviews",
                connect_store::Scope {
                    operations: ["call_status", "call_release", "sip_status", "sip_release"]
                        .map(String::from)
                        .to_vec(),
                    recipients: vec![],
                },
                "sdk-http-releaser-credential",
            )
            .await;
        // The first person with the rights over records of their own.
        let curator = f
            .issued(
                "reviews",
                connect_store::Scope {
                    operations: ["record_get", "record_redact", "record_delete"]
                        .map(String::from)
                        .to_vec(),
                    recipients: vec![],
                },
                "sdk-http-curator-credential",
            )
            .await;
        // The second person as the human who consents to a delegation.
        let consenter = f
            .issued(
                "agent",
                connect_store::Scope {
                    operations: ["credential.delegate", "close", "history", "operation.get"]
                        .map(String::from)
                        .to_vec(),
                    recipients: vec![
                        f.control("reviews").identity_id,
                        f.control("agent").identity_id,
                    ],
                },
                "sdk-http-consenter-credential",
            )
            .await;
        let spec = f.state.join("sdk-http-spec.json");
        init::private_write(
            &spec,
            &serde_json::to_vec(&json!({
                "project": project, "executable": env!("CARGO_BIN_EXE_connect"), "group": name,
                "owner": f.caller("owner", f.control("reviews"), true),
                "operator": f.caller("operator", f.control("operator"), true),
                "peer": f.caller("peer", f.control("agent"), true),
                "narrow": f.caller("narrow", narrow, true),
                "manager": f.caller("manager", manager, true),
                "trusted": f.caller("trusted", trusted, true),
                "developer": f.caller("developer", developer, true),
                "consenter": f.caller("consenter", consenter, true),
                "curator": f.caller("curator", curator, true),
                "releaser": f.caller("releaser", releaser, true),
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
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(std::fs::File::create(&stderr).unwrap()))
        .spawn()
        .unwrap();
        Self {
            f,
            name: name.into(),
            input: child.stdin.take().unwrap(),
            lines: BufReader::new(child.stdout.take().unwrap()).lines(),
            child,
            stderr,
            proven: Vec::new(),
            ended: None,
        }
    }
    fn report(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }
    /// The consumer's next line that is not the name of a proven function.
    async fn next(&mut self) -> Value {
        loop {
            let line = tokio::time::timeout(Duration::from_secs(150), self.lines.next_line())
                .await
                .expect("the consumer answered in time")
                .unwrap()
                .unwrap_or_else(|| panic!("the consumer ended: {}", self.report()));
            let value: Value = serde_json::from_str(&line).unwrap();
            match value["proven"].as_str() {
                Some(function) => self.proven.push(function.to_owned()),
                None => return value,
            }
        }
    }
    /// One line for the consumer, which waits for it.
    async fn tell(&mut self, value: Value) {
        self.input
            .write_all(format!("{value}\n").as_bytes())
            .await
            .unwrap();
    }
    /// The group ended well and proved exactly these functions.
    async fn finish(mut self, functions: &[&str]) {
        let finished = match self.ended.take() {
            Some(line) => line,
            None => self.next().await,
        };
        let status = self.child.wait().await.unwrap();
        let report = self.report();
        assert_eq!(
            finished,
            json!({"group": self.name, "done": true}),
            "consumer: {report}"
        );
        assert!(status.success(), "consumer: {report}");
        assert_eq!(self.proven, functions, "functions proven for {}", self.name);
        secrets_stay_out(&report, &self.f.state);
        self.f.server.shutdown().await.unwrap();
    }
}
/// Run one group in the installed consumer. It answers with the functions it
/// proved, and this program knows which functions the group has.
async fn group(name: &str, functions: &[&str]) {
    Consumer::start(name).await.finish(functions).await;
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
            "Conversation.files.begin",
            "Conversation.files.append",
            "Conversation.files.upload",
            "Conversation.files.inspect",
            "Conversation.files.issueUploadLink",
            "Conversation.files.appendByLink",
            "Conversation.files.uploadByLink",
            "Conversation.files.finish",
            "Conversation.files.read",
            "Conversation.files.download",
            "Conversation.files.issueDownloadLink",
            "Conversation.files.readByLink",
            "Conversation.files.downloadByLink",
            "Conversation.files.delete",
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
            "Client.contacts.startPairing",
            "Client.contacts.completePairing",
            "Client.contacts.state",
            "Client.contacts.revokePairing",
        ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_tasks_functions_match_http() {
    group("tasks", &["Client.tasks.command"]).await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_context_functions_match_http() {
    group(
        "context",
        &[
            "Conversation.context.view",
            "Conversation.context.deliveries",
        ],
    )
    .await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_inbox_functions_match_http() {
    group("inbox", &["Client.inbox.read"]).await;
}
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_availability_functions_match_http() {
    group(
        "availability",
        &["Client.availability.set", "Client.availability.get"],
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
    group("conversations", &["Client.conversations.list"]).await;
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
/// The reviewer's first proof of the helper verbs: a link issued by the
/// running server (its real, long token) goes through `application_bytes`
/// for an upload and for a download, and the bytes are the file's.
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_file_bytes_pass_a_real_link_of_the_server() {
    group("link", &["a real link passes application_bytes"]).await;
}
/// The reviewer's second proof: a request the helper cannot read is refused
/// as not sent, on both verbs, and the same helper answers the next call.
#[tokio::test]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_helper_lives_on_after_a_malformed_request() {
    group(
        "malformed",
        &["the helper lives on after a malformed request"],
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
    let mut consumer = Consumer::start("held").await;
    // The consumer opens the conversation; the files are made here.
    let room = consumer.next().await;
    let cid = room["room"]
        .as_str()
        .unwrap_or_else(|| panic!("{room}: {}", consumer.report()))
        .to_owned();
    let cid = cid.as_str();
    let f = &consumer.f;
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
    consumer.tell(json!({"file": a})).await;
    let refused = consumer.next().await;
    assert_eq!(
        refused,
        json!({"refused": {
            "kind": "application", "certainty": "read-only",
            "problem": {"code": 429, "category": "capacity", "reason": "capacity_exceeded"},
            "http": "capacity-exceeded",
        }}),
        "consumer: {}",
        consumer.report()
    );
    assert!(!finishing.is_finished());
    release.send(()).unwrap();
    assert_eq!(finishing.await.unwrap().state, "ready");
    consumer
        .f
        .server
        .store
        .set_artifact_verification_hook_for_test(None)
        .unwrap();
    // The same call again, made by the caller.
    consumer.tell(json!({})).await;
    let read = consumer.next().await;
    assert_eq!(
        read,
        json!({"read": STANDARD.encode(&a_bytes[..12]), "offset": 0}),
        "consumer: {}",
        consumer.report()
    );
    consumer.finish(&[]).await;
}
/// A provider call and a phone leg of the room, made in the server's Store
/// as its telephone worker's input: neither has an application operation.
fn call_and_leg(f: &Fixture, cid: &str) -> (String, String) {
    use connect_store::{Scope, VoiceRoute};
    let store = &f.server.store;
    let (reviews, agent) = (
        f.control("reviews").identity_id,
        f.control("agent").identity_id,
    );
    let until = chrono::Utc::now().timestamp() + 3_600;
    let administrator = store.issue(&reviews, Scope::operator(), until).unwrap();
    let caller = store
        .issue(&reviews, Scope::communications(vec![agent.clone()]), until)
        .unwrap();
    let callee = store
        .issue(&agent, Scope::communications(vec![reviews.clone()]), until)
        .unwrap();
    let route = VoiceRoute {
        id: "calls-route".into(),
        conversation_id: cid.into(),
        identity_id: agent.clone(),
        assistant_id: "12345678-1234-1234-1234-123456789012".into(),
        phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
        destinations: vec!["+14155550101".into()],
        enabled: true,
    };
    store
        .configure_voice_route(&administrator.id, &route)
        .unwrap();
    let Outcome::Call(call) = store
        .execute(
            &caller.id,
            &Operation::CallStart {
                request_id: "calls-start".into(),
                conversation_id: cid.into(),
                route_id: route.id.clone(),
                destination: route.destinations[0].clone(),
            },
        )
        .unwrap()
    else {
        panic!("expected a call")
    };
    let Outcome::Session(session) = store
        .execute(
            &caller.id,
            &Operation::SessionInvite {
                request_id: "calls-invite".into(),
                conversation_id: cid.into(),
                participant_id: agent,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("expected a session")
    };
    store
        .execute(
            &callee.id,
            &Operation::SessionAccept {
                request_id: "calls-accept".into(),
                conversation_id: cid.into(),
                session_id: session.id.clone(),
            },
        )
        .unwrap();
    let Outcome::SipLeg(leg) = store
        .execute(
            &caller.id,
            &Operation::SipDial {
                request_id: "calls-dial".into(),
                conversation_id: cid.into(),
                session_id: session.id,
                destination: "sip:peer@127.0.0.1:9".into(),
            },
        )
        .unwrap()
    else {
        panic!("expected a phone leg")
    };
    (call.id, leg.id)
}
/// Call and phone leg status against a real call and leg of this server.
/// A release succeeds only on a restored copy; on this server both releases
/// must carry the server's refusal, the same that plain HTTP answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_calls_functions_match_http() {
    let mut consumer = Consumer::start("calls").await;
    let room = consumer.next().await;
    let cid = room["room"]
        .as_str()
        .unwrap_or_else(|| panic!("{room}: {}", consumer.report()))
        .to_owned();
    let (call, leg) = call_and_leg(&consumer.f, &cid);
    consumer.tell(json!({"call": call, "leg": leg})).await;
    consumer
        .finish(&[
            "Conversation.calls.status",
            "Conversation.calls.release (refusal only: this server holds the call itself)",
            "Conversation.phoneLegs.status",
            "Conversation.phoneLegs.release (refusal only: this server holds the leg itself)",
        ])
        .await;
}

/// Wave 3, task access: the developer who owns a task issues and revokes a
/// grant for it. The task is made here in the server's Store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_task_access_functions_match_http() {
    use connect_protocol::tasks::{
        TaskCommand, TaskDefinition, TaskOutcome, TaskPermission, TaskRequest, TaskScope,
    };
    let mut consumer = Consumer::start("taskAccess").await;
    let room = consumer.next().await;
    let cid = room["room"]
        .as_str()
        .unwrap_or_else(|| panic!("{room}: {}", consumer.report()))
        .to_owned();
    let developer: Value = serde_json::from_slice(
        &std::fs::read(consumer.f.state.join("sdk-http-spec.json")).unwrap(),
    )
    .unwrap();
    let store = &consumer.f.server.store;
    let owner = store
        .authenticate(developer["developer"]["credential"].as_str().unwrap())
        .unwrap()
        .credential_id;
    let expires_at = chrono::Utc::now().timestamp() + 300;
    let TaskOutcome::Record(task) = store
        .execute_task(
            &owner,
            &TaskRequest::new(TaskCommand::Create {
                request_id: "node-task".into(),
                definition: TaskDefinition {
                    conversation_id: cid,
                    scope: TaskScope {
                        operations: vec![TaskPermission::Inbox, TaskPermission::History],
                        recipients: vec![consumer.f.control("agent").identity_id],
                        sms_enrollments: vec![],
                    },
                    expires_at,
                    initiating_event_id: None,
                },
            }),
        )
        .unwrap()
    else {
        panic!("expected a task")
    };
    consumer
        .tell(json!({"task": task.id, "expires": expires_at}))
        .await;
    consumer
        .finish(&["Client.tasks.issueAccess", "Client.tasks.revokeAccess"])
        .await;
}
/// Wave 3, transport discovery, also once the caller's sign-in is revoked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_discovery_functions_match_http() {
    let mut consumer = Consumer::start("discovery").await;
    assert_eq!(consumer.next().await, json!({"revoke": "owner"}));
    let store = &consumer.f.server.store;
    let administrator = store
        .authenticate(&consumer.f.control("operator").credential)
        .unwrap();
    let mine = store
        .authenticate(&consumer.f.control("reviews").credential)
        .unwrap();
    store.revoke(&administrator, &mine.credential_id).unwrap();
    consumer.tell(json!({})).await;
    consumer.finish(&["Client.discoverTransports"]).await;
}
/// Answers the consumer's questions until its group ends: a new device key,
/// a claim signed with it, and whose credential a secret is in the Store.
async fn answer_questions(consumer: &mut Consumer) {
    use connect_client::enrollment::{NativeEnrollment, NativeEnrollmentKey};
    use connect_protocol::provisioning::SigningAlgorithm;
    let mut key = None;
    let mut signed = 0;
    loop {
        let line = consumer.next().await;
        if let Some(secret) = line["authenticate"].as_str() {
            let actor = consumer.f.server.store.authenticate(secret).unwrap();
            consumer
                .tell(
                    json!({"credential_id": actor.credential_id, "identity_id": actor.identity_id}),
                )
                .await;
        } else if line["key"] == true {
            let new = NativeEnrollmentKey::generate(SigningAlgorithm::EdDSA).unwrap();
            consumer.tell(json!({"public_key": new.public_key()})).await;
            key = Some(new);
        } else if line.get("sign").is_some() {
            let offer: connect_protocol::enrollment::EnrollmentOffer =
                serde_json::from_value(line["sign"].clone()).unwrap();
            signed += 1;
            let directory = consumer.f.state.join(format!("node-enrollment-{signed}"));
            let key = key.take().expect("a key for this approval");
            let saved =
                NativeEnrollment::create(&directory, offer.clone(), offer.request.clone(), key)
                    .unwrap();
            consumer
                .tell(json!({"claim": serde_json::to_value(saved.claim().unwrap()).unwrap()}))
                .await;
        } else {
            // Not a question: the group's end.
            consumer.ended = Some(line);
            return;
        }
    }
}
/// Wave 3, the administration routes for credentials, enrollments and
/// delegations. Every issued credential is looked up in the server's Store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_administration_functions_match_http() {
    let mut consumer = Consumer::start("administration").await;
    answer_questions(&mut consumer).await;
    consumer
        .finish(&[
            "AdministrativeClient.credentials.issue",
            "AdministrativeClient.enrollments.approve",
            "AdministrativeClient.enrollments.revoke",
            "AdministrativeClient.delegations.issue",
        ])
        .await;
}
/// Wave 3, the enrollment claim. This program holds the new device's key and
/// signs the claim; the package sends it through the real command, keeps the
/// credential of its own claim and throws away one made for another
/// enrollment, device or key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_enrollment_functions_match_http() {
    let mut consumer = Consumer::start("enrollment").await;
    answer_questions(&mut consumer).await;
    consumer
        .finish(&[
            "Enrollment.claim",
            "Enrollment.claim (a credential for another enrollment, device or key is thrown away)",
            "Enrollment.claim (refused once the approval is revoked)",
        ])
        .await;
}
/// A Session that was invited and cancelled leaves a record of its metadata.
/// This ground is laid over the canonical HTTP commands; the functions under
/// test are not used for it.
async fn recorded_session(f: &Fixture) -> Value {
    use connect_client::canonical::CanonicalHttpClient;
    use connect_protocol::{
        session_control::{Action, Request},
        session_decisions::{Decision, Request as DecisionRequest},
    };
    let (reviews, agent) = (f.control("reviews"), f.control("agent"));
    let mut client = CanonicalHttpClient::open(ApplicationClientConfig {
        endpoint: f.server.http_address.unwrap(),
        credential: reviews.credential.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: 10_000,
    })
    .await
    .unwrap();
    let mut create =
        connect_client::conversations::CreateRequest::persistent(vec![agent.identity_id.clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("node-record-room", create)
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
    let own = participant(&reviews.identity_id);
    let sid = "node-record-session".to_owned();
    client
        .session_command(Request {
            operation_id: "node-record-invite".into(),
            conversation_id: room.id.clone(),
            session_id: sid.clone(),
            by_participant: Some(own.clone()),
            expected_revision: None,
            action: Action::Invite {
                participants: vec![participant(&agent.identity_id)],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["opus"]}),
            },
        })
        .await
        .unwrap();
    client
        .decide_session_invitation(DecisionRequest {
            operation_id: "node-record-cancel".into(),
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
    // The record is written after the answer; this ground waits for it.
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
    json!({"cid": room.id, "sid": sid, "uuid": uuid, "own": own, "revision": revision})
}
/// Makes the record larger than an answer may carry, through the trusted
/// Store, so that the server answers a fetch with a reference.
fn enlarge(f: &Fixture, made: &Value) {
    use connect_store::records::{RecordBytes, RecordMutationKind, RecordScope};
    let store = &f.server.store;
    let (cid, sid) = (made["cid"].as_str().unwrap(), made["sid"].as_str().unwrap());
    let handle = store
        .list_records("tnt_default", cid, Some(sid))
        .unwrap()
        .pop()
        .unwrap();
    store
        .mutate_record(
            &RecordScope {
                tenant_id: "tnt_default".into(),
                conversation_id: cid.into(),
                session_id: sid.into(),
            },
            "node-transport-fixture",
            RecordMutationKind::Redact,
            "node-transport-fixture-v1",
            &handle,
            |bytes| {
                let mut body: Value = serde_json::from_slice(&bytes.body).unwrap();
                body["analysis"][0]["body"]["transport_fixture_padding"] =
                    json!("p".repeat(3 * 1024 * 1024));
                Ok(Some(RecordBytes {
                    uuid: bytes.uuid.clone(),
                    body: serde_json::to_vec(&body).unwrap(),
                    manifest: bytes.manifest.clone(),
                }))
            },
        )
        .unwrap();
}
/// Wave 3, records: a recording fetched with the answer and as a reference,
/// the download of the referenced record, redaction and deletion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_records_functions_match_http() {
    let f = Fixture::with(|config| {
        config.record_https = Some(connect_server::canonical::RecordHttpsConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            server_name: "localhost".into(),
            capacity: 8,
            ttl_seconds: 30,
        });
    })
    .await;
    let made = recorded_session(&f).await;
    let mut consumer = Consumer::start_on("records", f).await;
    assert_eq!(consumer.next().await, json!({"ready": true}));
    consumer.tell(made.clone()).await;
    assert_eq!(consumer.next().await, json!({"enlarge": true}));
    enlarge(&consumer.f, &made);
    consumer.tell(json!({})).await;
    consumer
        .finish(&[
            "Session.recordings.fetch",
            "AdministrativeClient.records.redact",
            "Client.records.download",
            "AdministrativeClient.records.delete",
        ])
        .await;
}

const ASSISTANT: &str = "12345678-1234-1234-1234-123456789012";
const PHONE: &str = "+15555550101";
const SENDER: &str = "+15555550102";
/// Two conversations that both claim one telephone number, so that a signed
/// message from that number is held for an administrator's decision. The
/// message arrives as the provider sends it, through the real callback
/// listener.
struct HeldContacts {
    rooms: [String; 2],
    webhook: String,
    key: ed25519_dalek::SigningKey,
    _provider: wiremock::MockServer,
}
impl HeldContacts {
    async fn arrive(&self, id: &str) {
        use ed25519_dalek::Signer;
        let value = json!({"data":{"id":id,"event_type":"message.received","payload":{"id":format!("resource-{id}"),"from":{"phone_number":PHONE},"to":[{"phone_number":SENDER}],"text":"held for a decision"}}});
        let raw = serde_json::to_vec(&value).unwrap();
        let stamp = chrono::Utc::now().timestamp().to_string();
        let signature = self.key.sign(&[stamp.as_bytes(), b"|", &raw].concat());
        let answer = reqwest::Client::new()
            .post(&self.webhook)
            .header(
                "telnyx-signature-ed25519",
                STANDARD.encode(signature.to_bytes()),
            )
            .header("telnyx-timestamp", stamp)
            .body(raw)
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), 204);
    }
}
use connect_connector_api::Connector;
use connect_protocol::provisioning::*;
use connect_server::canonical_messages::{
    CanonicalMessagesConfig, MessageAccount, TelnyxCallbacks,
};
use connect_store::{ProviderMessageEndpoint, Route, Scope};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};
fn endpoint(
    f: &Fixture,
    root: &str,
    identity: &str,
    name: &str,
    transport: EndpointTransport,
    address: &str,
    secret: &str,
) -> String {
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .server
        .store
        .execute_provisioning(
            root,
            ProvisioningCommand::Endpoint {
                operation_id: format!("enroll-{name}"),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: format!("{name}-device"),
                    kind: "service".into(),
                    platform: "provider-message-fixture".into(),
                },
                transport,
                address: address.into(),
                capabilities: vec!["messaging".into()],
                secret_ref: Some(secret.into()),
            },
        )
        .unwrap()
    else {
        panic!("endpoint")
    };
    f.server
        .store
        .execute_provisioning(
            root,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("verify-{name}"),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "isolated-fixture".into(),
            },
        )
        .unwrap();
    endpoint_id
}

/// Configures the routes and restarts the server with the provider's
/// callback listener. The listeners keep their addresses.
async fn held_contacts(mut f: Fixture) -> (Fixture, HeldContacts) {
    let (client, peer) = (f.control("reviews"), f.control("agent"));
    let store = f.server.store.clone();
    let root = store
        .authenticate(&f.control("operator").credential)
        .unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: ai, ..
    } = store
        .execute_provisioning(
            &root.credential_id,
            ProvisioningCommand::Identity {
                operation_id: "message-ai".into(),
                alias: "message-ai".into(),
                kind: IdentityKind::Ai,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("identity")
    };
    let until = chrono::Utc::now().timestamp() + 900;
    let key = store.issue(&ai, Scope::operator(), until).unwrap();
    let alice = store
        .issue(&client.identity_id, Scope::operator(), until)
        .unwrap();
    // Creating a conversation with an AI takes the wider sign-in.
    let creator = f
        .issued("reviews", Scope::operator(), "contacts-creator")
        .await;
    let mut native = connect_client::canonical::CanonicalClient::open(creator)
        .await
        .unwrap();
    let mut rooms = Vec::new();
    for name in ["node-provider-room", "node-provider-overlap-room"] {
        let mut create = connect_client::conversations::CreateRequest::persistent(vec![
            ai.clone(),
            peer.identity_id.clone(),
        ]);
        create.tenant_id = Some("tnt_default".into());
        rooms.push(native.create_conversation(name, create).await.unwrap().id);
    }
    native.close();
    let member = |room: &str| {
        store
            .membership_snapshot(&alice.id, room)
            .unwrap()
            .participants
            .iter()
            .find(|m| m.identity_id == ai)
            .unwrap()
            .participant_id
            .clone()
    };
    store
        .configure_route(
            &root.credential_id,
            &Route {
                id: "canonical-vapi".into(),
                identity_id: ai.clone(),
                credential_id: key.id,
                conversation_id: rooms[0].clone(),
                connector: "vapi".into(),
                target: ASSISTANT.into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    let chat = endpoint(
        &f,
        &root.credential_id,
        &ai,
        "chat",
        EndpointTransport::VapiChat,
        ASSISTANT,
        "MESSAGE_VAPI",
    );
    let mut endpoints = vec![ProviderMessageEndpoint {
        route_id: "canonical-vapi".into(),
        connector: "vapi".into(),
        transport: EndpointTransport::VapiChat,
        endpoint_id: chat,
        source_endpoint_id: None,
        account_credential_id: root.credential_id.clone(),
        secret_reference: "MESSAGE_VAPI".into(),
    }];
    let target = endpoint(
        &f,
        &root.credential_id,
        &client.identity_id,
        "sms-contact",
        EndpointTransport::Sms,
        PHONE,
        "MESSAGE_SMS",
    );
    let source = endpoint(
        &f,
        &root.credential_id,
        &root.identity_id,
        "sms-source",
        EndpointTransport::Sms,
        SENDER,
        "MESSAGE_SMS",
    );
    for (route, room) in ["canonical-sms", "overlapping-sms"].iter().zip(&rooms) {
        store
            .configure_route(
                &root.credential_id,
                &Route {
                    id: (*route).into(),
                    identity_id: client.identity_id.clone(),
                    credential_id: alice.id.clone(),
                    conversation_id: room.clone(),
                    connector: "telnyx".into(),
                    target: PHONE.into(),
                    source: Some(SENDER.into()),
                    enabled: true,
                    incoming_to: connect_protocol::messages::MessageAudience::Participants(vec![
                        member(room),
                    ]),
                },
            )
            .unwrap();
        endpoints.push(ProviderMessageEndpoint {
            route_id: (*route).into(),
            connector: "telnyx".into(),
            transport: EndpointTransport::Sms,
            endpoint_id: target.clone(),
            source_endpoint_id: Some(source.clone()),
            account_credential_id: root.credential_id.clone(),
            secret_reference: "MESSAGE_SMS".into(),
        });
    }
    let grants = connect_store::SmsGrantSnapshot {
        revision: 1,
        grants: rooms
            .iter()
            .enumerate()
            .map(|(index, room)| connect_store::SmsGrant {
                id: format!("reviewed-{index}"),
                phone: PHONE.into(),
                sender: SENDER.into(),
                conversation_id: room.clone(),
                purpose: "Requested local test".into(),
                consent_id: "reviewed-form".into(),
                disclosure_version: "v1".into(),
                disclosure_text: "Explicit fixture consent".into(),
                submitted_at: chrono::Utc::now().timestamp() - 400,
                approved_at: chrono::Utc::now().timestamp() - 300,
                expires_at: chrono::Utc::now().timestamp() + 3600,
            })
            .collect(),
    };
    store.refresh_sms_grants("fixture", &grants).unwrap();
    drop(store);

    // The provider that would be asked if a held message were delivered.
    let provider = MockServer::start().await;
    Mock::given(method("GET")).and(path(format!("/assistant/{ASSISTANT}"))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":ASSISTANT,"model":{"messages":[{"role":"system","content":"Context: {{connect_context}}"}]}}))).mount(&provider).await;
    Mock::given(method("POST"))
        .and(path("/chat"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"id":"chat","output":[{"role":"assistant","content":"noted"}]}),
            ),
        )
        .mount(&provider)
        .await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":{"id":"message"}})))
        .mount(&provider)
        .await;
    let drivers: Vec<Arc<dyn Connector>> = vec![
        Arc::new(
            connect_connectors::Vapi::with_reference("fake-vapi", &provider.uri(), "MESSAGE_VAPI")
                .unwrap(),
        ),
        Arc::new(
            connect_connectors::Telnyx::with_reference("fake-sms", &provider.uri(), "MESSAGE_SMS")
                .unwrap(),
        ),
    ];
    let key = ed25519_dalek::SigningKey::from_bytes(&[17; 32]);
    f.config.bind = f.server.address;
    f.config.http_bind = f.server.http_address;
    f.config.provider_messages = Some(CanonicalMessagesConfig {
        operator_credential_id: root.credential_id.clone(),
        accounts: vec![
            MessageAccount {
                connector: "vapi".into(),
                secret_reference: "MESSAGE_VAPI".into(),
                receive_only: false,
            },
            MessageAccount {
                connector: "telnyx".into(),
                secret_reference: "MESSAGE_SMS".into(),
                receive_only: false,
            },
        ],
        endpoints,
        routes: vec![],
        telnyx_callbacks: Some(TelnyxCallbacks {
            bind: "127.0.0.1:0".parse().unwrap(),
            verification_key: STANDARD.encode(key.verifying_key().to_bytes()),
        }),
    });
    f.server.shutdown().await.unwrap();
    f.server =
        RunningCanonicalServer::start_with_message_drivers(f.config.clone(), Some(drivers), None)
            .await
            .unwrap();
    // A restart keeps the consent but not its lease: grant it again.
    f.server
        .store
        .refresh_sms_grants("fixture", &grants)
        .unwrap();
    let held = HeldContacts {
        rooms: [rooms[0].clone(), rooms[1].clone()],
        webhook: format!(
            "http://{}/webhooks/telnyx",
            f.server.telnyx_callback_address.unwrap()
        ),
        key,
        _provider: provider,
    };
    (f, held)
}

/// Wave 3, incoming contacts: two held messages, listed page by page, read,
/// one resolved into a conversation and one rejected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_incoming_contacts_functions_match_http() {
    let (f, held) = held_contacts(Fixture::new().await).await;
    held.arrive("node-held-one").await;
    held.arrive("node-held-two").await;
    let mut consumer = Consumer::start_on("incomingContacts", f).await;
    assert_eq!(consumer.next().await, json!({"ready": true}));
    consumer.tell(json!({"rooms": held.rooms})).await;
    consumer
        .finish(&[
            "AdministrativeClient.incomingContacts.list",
            "AdministrativeClient.incomingContacts.get",
            "AdministrativeClient.incomingContacts.resolve",
            "AdministrativeClient.incomingContacts.reject",
        ])
        .await;
}

/// The release of a call and of a phone leg succeeds only on a restored copy
/// of an installation. The shared scene makes such a copy; the server of
/// this test starts on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_call_and_phone_leg_release_match_http_on_a_restored_copy() {
    let (temp, state) = Fixture::installation();
    let load =
        |name: &str| CanonicalClientConfig::load(&state.join(format!("{name}.toml"))).unwrap();
    let held = copied_calls::hold_a_leg_and_a_call_on_a_copy(
        CanonicalServerConfig::load(&state.join("server.toml")).unwrap(),
        copied_calls::People {
            member: &load("reviews").credential,
            peer: &load("agent").identity_id,
            operator: &load("operator").credential,
        },
    )
    .await;
    let f = Fixture::started(temp, state, |_| {}).await;
    let mut consumer = Consumer::start_on("copiedCalls", f).await;
    assert_eq!(consumer.next().await, json!({"ready": true}));
    consumer
        .tell(json!({"room": held.conversation_id, "call": held.call_id, "leg": held.sip_leg_id}))
        .await;
    consumer
        .finish(&[
            "Conversation.calls.status",
            "Conversation.calls.release",
            "Conversation.phoneLegs.status",
            "Conversation.phoneLegs.release",
        ])
        .await;
}

/// No bound of the package or its helper lies below the server's own 1 MiB
/// for a file piece: a piece above 64 KiB reaches the server and the
/// server's answer comes back; only above 1 MiB nothing is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node consumer via CONNECT_GATE6_NODE_APPLICATION_CONSUMER under .local"]
async fn node_sdk_file_piece_above_64_kib_reaches_the_server() {
    // The server's own maximum for a piece.
    let f = Fixture::with(|config| config.limits.artifact_chunk_bytes = 1024 * 1024).await;
    let mut consumer = Consumer::start_on("largePiece", f).await;
    for expected in [
        json!({"answer": "two pieces of 100 KiB", "accepted": true}),
        json!({"answer": "a megabyte", "accepted": true}),
        json!({"answer": "above a megabyte", "sent": false}),
    ] {
        assert_eq!(consumer.next().await, expected, "{}", consumer.report());
    }
    consumer.finish(&[]).await;
}
