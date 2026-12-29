#![recursion_limit = "256"]
//! An operator sets up SMS and Vapi chat routes in the server's own
//! configuration file. Everything else comes from the public HTTP interface,
//! and providers are local stand-ins.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalHttpClient,
    MessageDraft,
};
use connect_connector_api::Connector;
use connect_protocol::{
    credential_issuance::CredentialIssueRequest, messages::MessageAudience, provisioning::*,
    Operation, Outcome,
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    canonical_messages::CanonicalMessagesConfig,
    cli::canonical_init,
    SmsPolicy,
};
use connect_store::{SmsGrant, SmsGrantSnapshot};
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use wiremock::{
    matchers::{header, method, path},
    Mock, MockServer, ResponseTemplate,
};

const ASSISTANT: &str = "12345678-1234-1234-1234-123456789012";
const PHONE: &str = "+15555550101";
const NUMBER: &str = "+15555550102";

/// One installation, as `connect init` leaves it, with the resources that an
/// operator creates before setting up a provider.
struct Installation {
    _temp: tempfile::TempDir,
    state: PathBuf,
    operator: ApplicationClientConfig,
    operator_identity: String,
    operator_credential: String,
    person: String,
    assistant: String,
    person_credential: String,
    assistant_credential: String,
    conversation: String,
    person_participant: String,
    assistant_participant: String,
}

fn free_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// The installed program, serving the configuration file of the installation.
struct Program(tokio::process::Child);
impl Program {
    async fn serve(state: &Path, provider: Option<&str>) -> Self {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"));
        command
            .args(["serve", "--config"])
            .arg(state.join("server.toml"))
            .env_remove("CONNECT_SECRET_REFERENCES")
            .env_remove("CONNECT_SMS_AUTHORITY_URL");
        if let Some(base) = provider {
            command
                .env("CONNECT_VAPI_API_BASE_URL", base)
                .env("ROUTE_TEST_VAPI", "fake-vapi");
        }
        let log = state.with_extension("log");
        let mut child = command
            .kill_on_drop(true)
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.starts_with("http_json=") {
                    return true;
                }
            }
            false
        })
        .await;
        assert!(
            matches!(ready, Ok(true)),
            "server is not ready ({ready:?}): {}",
            std::fs::read_to_string(&log).unwrap()
        );
        // Keep draining, so the program can never block on this pipe.
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
        Self(child)
    }
    async fn stop(mut self) {
        let pid = rustix::process::Pid::from_raw(self.0.id().unwrap() as i32).unwrap();
        rustix::process::kill_process(pid, rustix::process::Signal::TERM).unwrap();
        assert!(self.0.wait().await.unwrap().success());
    }
}

impl Installation {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("installation");
        canonical_init::initialize_with_http(&state, true, free_port(), Some(free_port())).unwrap();
        let program = Program::serve(&state, None).await;
        let operator =
            ApplicationClientConfig::load(&state.join("operator.application.toml")).unwrap();
        let mut admin = ApplicationClient::open(operator.clone()).await.unwrap();
        let person = admin.resolve("connect:reviews@local").await.unwrap().id;
        let ProvisioningOutcome::Identity {
            identity_id: assistant,
            ..
        } = admin
            .provision(ProvisioningCommand::Identity {
                operation_id: "route-assistant".into(),
                alias: "route-assistant".into(),
                kind: IdentityKind::Ai,
                display_name: None,
            })
            .await
            .unwrap()
        else {
            panic!("identity")
        };
        let mut create = connect_client::conversations::CreateRequest::persistent(vec![
            person.clone(),
            assistant.clone(),
        ]);
        create.tenant_id = Some("tnt_default".into());
        let room = CanonicalHttpClient::open(operator.clone())
            .await
            .unwrap()
            .create_conversation("route-room", create)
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
        let mut delegates = Vec::new();
        for identity in [&person, &assistant] {
            delegates.push(
                admin
                    .issue_scoped_credential(CredentialIssueRequest {
                        operation_id: format!("delegate-{identity}"),
                        identity_id: identity.clone(),
                        operations: vec!["send".into(), "history".into(), "context_view".into()],
                        recipients: room
                            .participants
                            .iter()
                            .map(|p| p.identity_id.clone())
                            .collect(),
                        expires_at: chrono::Utc::now().timestamp() + 600,
                    })
                    .await
                    .unwrap(),
            );
        }
        program.stop().await;
        Self {
            _temp: temp,
            state,
            operator,
            operator_identity: delegates[0].issuer_identity_id.clone(),
            operator_credential: delegates[0].issuer_credential_id.clone(),
            person_credential: delegates[0].credential_id.clone(),
            assistant_credential: delegates[1].credential_id.clone(),
            person_participant: participant(&person),
            assistant_participant: participant(&assistant),
            person,
            assistant,
            conversation: room.id,
        }
    }
    /// Add verified Endpoints: name, Identity, transport, address and key name.
    async fn endpoints(
        &self,
        wanted: &[(&str, &str, EndpointTransport, &str, &str)],
    ) -> Vec<String> {
        let program = Program::serve(&self.state, None).await;
        let mut admin = ApplicationClient::open(self.operator.clone())
            .await
            .unwrap();
        let mut created = Vec::new();
        for (name, identity, transport, address, secret) in wanted {
            let ProvisioningOutcome::Endpoint { endpoint_id, .. } = admin
                .provision(ProvisioningCommand::Endpoint {
                    operation_id: format!("endpoint-{name}"),
                    identity_id: (*identity).into(),
                    device: DeviceSpec {
                        id: format!("{name}-device"),
                        kind: "service".into(),
                        platform: "route-test".into(),
                    },
                    transport: transport.clone(),
                    address: (*address).into(),
                    capabilities: vec!["messaging".into()],
                    secret_ref: Some((*secret).into()),
                })
                .await
                .unwrap()
            else {
                panic!("endpoint")
            };
            admin
                .provision(ProvisioningCommand::VerifyEndpoint {
                    operation_id: format!("verify-{name}"),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "local-stand-in".into(),
                })
                .await
                .unwrap();
            created.push(endpoint_id);
        }
        program.stop().await;
        created
    }
    async fn chat_endpoint(&self) -> String {
        self.endpoints(&[(
            "chat",
            &self.assistant,
            EndpointTransport::VapiChat,
            ASSISTANT,
            "ROUTE_TEST_VAPI",
        )])
        .await
        .remove(0)
    }
    fn chat_settings(&self, endpoint: &str, target: &str, audience: &str) -> String {
        format!(
            r#"
[provider_messages]
operator_credential_id = "{operator}"

[[provider_messages.accounts]]
connector = "vapi"
secret_reference = "ROUTE_TEST_VAPI"

[[provider_messages.endpoints]]
route_id = "assistant-chat"
connector = "vapi"
transport = "vapi-chat"
endpoint_id = "{endpoint}"
account_credential_id = "{operator}"
secret_reference = "ROUTE_TEST_VAPI"

[[provider_messages.routes]]
id = "assistant-chat"
connector = "vapi"
identity_id = "{identity}"
credential_id = "{credential}"
conversation_id = "{conversation}"
target = "{target}"
incoming_to = {audience}
enabled = true
"#,
            operator = self.operator_credential,
            identity = self.assistant,
            credential = self.assistant_credential,
            conversation = self.conversation,
        )
    }
    /// The configuration file with the given settings added at its end.
    fn configured(&self, settings: &str) -> PathBuf {
        let mut text = std::fs::read_to_string(self.state.join("server.toml")).unwrap();
        text.push_str(settings);
        let file = self.state.join("configured.toml");
        std::fs::write(&file, text).unwrap();
        file
    }
    async fn start(
        &self,
        settings: &str,
        driver: Arc<dyn Connector>,
        policy: Option<Arc<dyn SmsPolicy>>,
    ) -> anyhow::Result<RunningCanonicalServer> {
        let config = CanonicalServerConfig::load(&self.configured(settings))?;
        RunningCanonicalServer::start_with_message_drivers(config, Some(vec![driver]), policy).await
    }
    async fn say(&self, name: &str, to: &str, text: &str) {
        CanonicalHttpClient::open(self.operator.clone())
            .await
            .unwrap()
            .send_message(
                &format!("say-{name}"),
                &self.conversation,
                &format!("message-{name}"),
                MessageDraft::text(MessageAudience::Participants(vec![to.into()]), text),
            )
            .await
            .unwrap();
    }
    /// Wait until a delivery has `state` and return its job.
    async fn delivery(&self, state: &str) -> String {
        let mut client = ApplicationClient::open(self.operator.clone())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let status = Operation::ProviderStatus {
                    conversation_id: self.conversation.clone(),
                };
                let status = client.execute(status.try_into().unwrap()).await.unwrap();
                let Outcome::ProviderStatus { deliveries } = status else {
                    panic!("provider status")
                };
                if let Some(found) = deliveries.into_iter().find(|d| d.state == state) {
                    return found.job_id;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }
}

fn vapi(base: &str) -> Arc<dyn Connector> {
    Arc::new(
        connect_connectors::Vapi::with_reference("fake-vapi", base, "ROUTE_TEST_VAPI").unwrap(),
    )
}
/// Wait for `count` requests to `route` and return their bodies.
async fn requests(mock: &MockServer, route: &str, count: usize) -> Vec<Value> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let found: Vec<Value> = mock
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter(|r| r.method.as_str() == "POST" && r.url.path() == route)
                .map(|r| serde_json::from_slice(&r.body).unwrap())
                .collect();
            if found.len() >= count {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
fn answer() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "id": "chat-1", "output": [{"role": "assistant", "content": "Answer from the assistant"}]
    }))
}
async fn chat_stand_in(chat: ResponseTemplate) -> MockServer {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(header("authorization", "Bearer fake-vapi"))
        .and(path(format!("/assistant/{ASSISTANT}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": ASSISTANT,
            "model": {"messages": [{"role": "system", "content": "Context: {{connect_context}}"}]}
        })))
        .mount(&mock)
        .await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer fake-vapi"))
        .and(path("/chat"))
        .respond_with(chat)
        .mount(&mock)
        .await;
    mock
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_installed_program_sets_up_a_vapi_chat_route_from_its_configuration_and_keeps_it() {
    let installation = Installation::new().await;
    let endpoint = installation.chat_endpoint().await;
    let settings = installation.chat_settings(&endpoint, ASSISTANT, "\"all\"");
    std::fs::copy(
        installation.configured(&settings),
        installation.state.join("server.toml"),
    )
    .unwrap();
    let mock = chat_stand_in(answer()).await;
    // The second start finds the route that the first one saved.
    for round in 1..=2 {
        let program = Program::serve(&installation.state, Some(&mock.uri())).await;
        let question = format!("Question {round}");
        installation
            .say(
                &round.to_string(),
                &installation.assistant_participant,
                &question,
            )
            .await;
        let sent = requests(&mock, "/chat", round).await;
        assert!(sent[round - 1].to_string().contains(&question));
        let mut client = CanonicalHttpClient::open(installation.operator.clone())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let page = client
                    .history(
                        &installation.conversation,
                        serde_json::from_value(json!({"limit": 100})).unwrap(),
                    )
                    .await
                    .unwrap();
                let answers = page
                    .messages
                    .iter()
                    .filter(|m| m.body == "Answer from the assistant")
                    .count();
                if answers == round {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        program.stop().await;
    }
    assert_eq!(requests(&mock, "/chat", 2).await.len(), 2);
}

struct Enrollment(SmsGrantSnapshot);
#[async_trait::async_trait]
impl SmsPolicy for Enrollment {
    fn source(&self) -> &str {
        "route-test"
    }
    async fn snapshot(&self) -> anyhow::Result<SmsGrantSnapshot> {
        Ok(self.0.clone())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_acknowledges_a_rejected_chat_job_on_the_stopped_server() {
    let installation = Installation::new().await;
    let endpoint = installation.chat_endpoint().await;
    let settings = installation.chat_settings(&endpoint, ASSISTANT, "\"all\"");
    let config = installation.state.join("server.toml");
    std::fs::copy(installation.configured(&settings), &config).unwrap();
    let mock = chat_stand_in(ResponseTemplate::new(400)).await;
    let discard = |job: &str| {
        let done = std::process::Command::new(env!("CARGO_BIN_EXE_connect"))
            .args(["discard-failed-chat", "--job-id", job, "--server-config"])
            .arg(&config)
            .arg("--config")
            .arg(installation.state.join("operator.toml"))
            .output()
            .unwrap();
        (
            done.status.success(),
            String::from_utf8(done.stderr).unwrap(),
        )
    };

    let program = Program::serve(&installation.state, Some(&mock.uri())).await;
    let assistant = &installation.assistant_participant;
    installation.say("rejected", assistant, "Question").await;
    let job = installation.delivery("failed").await;
    let (done, said) = discard(&job);
    assert!(!done && said.contains("Stop the server"), "{said}");
    program.stop().await;

    let (done, said) = discard(&job);
    assert!(done, "{said}");
    assert!(!discard(&job).0, "one acknowledgement is enough");
    assert!(!discard("unknown-job").0);

    let program = Program::serve(&installation.state, Some(&mock.uri())).await;
    assert_eq!(installation.delivery("cancelled").await, job);
    // The next message goes out, and the rejected one does not go out again.
    installation.say("next", assistant, "New question").await;
    let sent = requests(&mock, "/chat", 2).await;
    assert_eq!(sent.len(), 2);
    assert!(sent[1]["input"].to_string().contains("New question"));
    program.stop().await;
}

/// A message waits behind another one for the assistant. While it waits, its
/// sender's key is revoked; a second sender's key runs out. The worker asks
/// before it speaks to the provider: neither message reaches the provider.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_message_never_reaches_the_provider_after_its_sender_s_key_ended() {
    let installation = Installation::new().await;
    let endpoint = installation.chat_endpoint().await;
    let settings = installation.chat_settings(&endpoint, ASSISTANT, "\"all\"");
    let config = installation.state.join("server.toml");
    std::fs::copy(installation.configured(&settings), &config).unwrap();
    // The provider takes six seconds for each answer, so later messages wait.
    let mock = chat_stand_in(answer().set_delay(Duration::from_secs(6))).await;
    let program = Program::serve(&installation.state, Some(&mock.uri())).await;
    let mut admin = ApplicationClient::open(installation.operator.clone())
        .await
        .unwrap();
    let mut sender = Vec::new();
    for (name, seconds) in [
        ("revoked-sender", 600),
        ("short-sender", 4),
        ("reader", 600),
    ] {
        let issued = admin
            .issue_scoped_credential(CredentialIssueRequest {
                operation_id: name.into(),
                identity_id: installation.person.clone(),
                operations: vec![
                    "send".into(),
                    "history".into(),
                    "context_view".into(),
                    "provider_status".into(),
                ],
                recipients: vec![installation.person.clone(), installation.assistant.clone()],
                expires_at: chrono::Utc::now().timestamp() + seconds,
            })
            .await
            .unwrap();
        let mut client = installation.operator.clone();
        client.credential = issued.credential.clone();
        sender.push((issued.credential_id, client));
    }
    let assistant = &installation.assistant_participant;
    installation.say("first", assistant, "First question").await;
    requests(&mock, "/chat", 1).await;
    for ((_, client), text) in sender.iter().zip(["Revoked question", "Expired question"]) {
        CanonicalHttpClient::open(client.clone())
            .await
            .unwrap()
            .send_message(
                &format!("say-{text}").replace(' ', "-"),
                &installation.conversation,
                &format!("message-{text}").replace(' ', "-"),
                MessageDraft::text(MessageAudience::Participants(vec![assistant.clone()]), text),
            )
            .await
            .unwrap();
    }
    // While a provider request is in flight the server may answer a
    // revocation "authority-busy"; the operator repeats the same request.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match admin
                .provision(ProvisioningCommand::RevokeCredential {
                    operation_id: "end-the-sender".into(),
                    credential_id: sender[0].0.clone(),
                })
                .await
            {
                Ok(_) => break,
                Err(connect_client::ClientError::Application(error))
                    if error.code == "authority-busy" =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
                Err(error) => panic!("{error}"),
            }
        }
    })
    .await
    .unwrap();
    // The person sees both waiting deliveries end cancelled.
    let mut reader = ApplicationClient::open(sender[2].1.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            let status = Operation::ProviderStatus {
                conversation_id: installation.conversation.clone(),
            };
            let Outcome::ProviderStatus { deliveries } =
                reader.execute(status.try_into().unwrap()).await.unwrap()
            else {
                panic!("provider status")
            };
            let states: Vec<String> = deliveries.into_iter().map(|d| d.state).collect();
            if states == ["cancelled", "cancelled"] {
                break;
            }
            assert!(
                states.iter().all(|s| s == "pending" || s == "cancelled") && states.len() == 2,
                "{states:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // The first message was answered.
    installation.delivery("completed").await;
    // A later message is sent, so the worker has gone past the two.
    installation.say("later", assistant, "Later question").await;
    let sent = requests(&mock, "/chat", 2).await;
    assert_eq!(sent.len(), 2);
    // What is asked of the provider is in `input`; the conversation's context
    // may still show the accepted messages.
    assert!(sent[0]["input"].to_string().contains("First question"));
    assert!(sent[1]["input"].to_string().contains("Later question"));
    for request in &sent {
        let input = request["input"].to_string();
        assert!(!input.contains("Revoked question") && !input.contains("Expired question"));
    }
    program.stop().await;
}

/// A key is ended at once while the provider is still answering an earlier
/// message of the same conversation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_is_revoked_at_once_while_the_provider_is_answering() {
    // The provider stand-in does not answer while this test runs.
    let waited = revocation_beside_a_provider_request(Duration::from_secs(90)).await;
    assert!(waited.1 < Duration::from_secs(1), "{:?}", waited.1);
    assert_eq!(
        waited.0, 0,
        "answered busy {} times, {:?}",
        waited.0, waited.1
    );
}

async fn revocation_beside_a_provider_request(delay: Duration) -> (u32, Duration) {
    let installation = Installation::new().await;
    let endpoint = installation.chat_endpoint().await;
    let settings = installation.chat_settings(&endpoint, ASSISTANT, "\"all\"");
    let config = installation.state.join("server.toml");
    std::fs::copy(installation.configured(&settings), &config).unwrap();
    let mock = chat_stand_in(answer().set_delay(delay)).await;
    let program = Program::serve(&installation.state, Some(&mock.uri())).await;
    let mut admin = ApplicationClient::open(installation.operator.clone())
        .await
        .unwrap();
    let issued = admin
        .issue_scoped_credential(CredentialIssueRequest {
            operation_id: "bystander".into(),
            identity_id: installation.person.clone(),
            operations: vec!["history".into()],
            recipients: vec![installation.person.clone()],
            expires_at: chrono::Utc::now().timestamp() + 600,
        })
        .await
        .unwrap();
    let assistant = &installation.assistant_participant;
    installation.say("first", assistant, "First question").await;
    requests(&mock, "/chat", 1).await;
    let started = std::time::Instant::now();
    let mut busy = 0;
    loop {
        match admin
            .provision(ProvisioningCommand::RevokeCredential {
                operation_id: "end-the-bystander".into(),
                credential_id: issued.credential_id.clone(),
            })
            .await
        {
            Ok(_) => break,
            Err(connect_client::ClientError::Application(error))
                if error.code == "authority-busy" =>
            {
                busy += 1;
                eprintln!("MEASURED busy answer {busy} at {:?}", started.elapsed());
                assert!(started.elapsed() < Duration::from_secs(120));
            }
            Err(error) => panic!("{error}"),
        }
    }
    let waited = started.elapsed();
    if delay < Duration::from_secs(10) {
        // The bystander's revocation cancelled nothing: the message that
        // was with the provider is answered and its answer delivered.
        installation.delivery("completed").await;
        assert_eq!(requests(&mock, "/chat", 1).await.len(), 1);
    }
    program.stop().await;
    (busy, waited)
}

/// How the sender's authority ends while the provider is answering.
#[derive(Clone, Copy, PartialEq)]
enum Ending {
    Revoked,
    RanOut,
    Closed,
}

/// The provider's answer to a message arrives after the sender's key ended.
/// The outcome is recorded with the provider's ID and the reason, the answer
/// is not delivered, the server goes on, another sender's next message is
/// delivered, and a restart sends nothing again.
async fn the_answer_arrives_after_the_sender_s_key_ended(ending: Ending) {
    let installation = Installation::new().await;
    let endpoint = installation.chat_endpoint().await;
    let settings = installation.chat_settings(&endpoint, ASSISTANT, "\"all\"");
    let config = installation.state.join("server.toml");
    std::fs::copy(installation.configured(&settings), &config).unwrap();
    let mock = chat_stand_in(answer().set_delay(Duration::from_secs(5))).await;
    let program = Program::serve(&installation.state, Some(&mock.uri())).await;
    let mut admin = ApplicationClient::open(installation.operator.clone())
        .await
        .unwrap();
    let mut keys = Vec::new();
    for name in ["sender", "reader"] {
        let seconds = if name == "sender" && ending == Ending::RanOut {
            3
        } else {
            600
        };
        let issued = admin
            .issue_scoped_credential(CredentialIssueRequest {
                operation_id: name.into(),
                identity_id: installation.person.clone(),
                operations: vec![
                    "send".into(),
                    "history".into(),
                    "context_view".into(),
                    "provider_status".into(),
                    "close".into(),
                ],
                recipients: vec![installation.person.clone(), installation.assistant.clone()],
                expires_at: chrono::Utc::now().timestamp() + seconds,
            })
            .await
            .unwrap();
        let mut client = installation.operator.clone();
        client.credential = issued.credential.clone();
        keys.push((issued.credential_id, client));
    }
    let assistant = &installation.assistant_participant;
    CanonicalHttpClient::open(keys[0].1.clone())
        .await
        .unwrap()
        .send_message(
            "say-sender",
            &installation.conversation,
            "message-sender",
            MessageDraft::text(
                MessageAudience::Participants(vec![assistant.clone()]),
                "Sender question",
            ),
        )
        .await
        .unwrap();
    requests(&mock, "/chat", 1).await;
    if ending == Ending::Revoked {
        let started = std::time::Instant::now();
        admin
            .provision(ProvisioningCommand::RevokeCredential {
                operation_id: "end-the-sender".into(),
                credential_id: keys[0].0.clone(),
            })
            .await
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    if ending == Ending::Closed {
        let started = std::time::Instant::now();
        CanonicalHttpClient::open(installation.operator.clone())
            .await
            .unwrap()
            .close_conversation(
                "close-in-flight",
                &installation.conversation,
                Default::default(),
            )
            .await
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    // The same person's other key sees the outcome and its reason.
    let mut reader = ApplicationClient::open(keys[1].1.clone()).await.unwrap();
    let mut seen = String::new();
    let recorded = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let status = Operation::ProviderStatus {
                conversation_id: installation.conversation.clone(),
            };
            let Outcome::ProviderStatus { deliveries } =
                reader.execute(status.try_into().unwrap()).await.unwrap()
            else {
                panic!("provider status")
            };
            seen = format!("{deliveries:?}");
            assert_eq!(deliveries.len(), 1, "{seen}");
            let delivery = &deliveries[0];
            if delivery.state != "sending" {
                return delivery.clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("still {seen}"));
    assert_eq!(recorded.state, "accepted", "{seen}");
    assert!(recorded.provider_id.is_some(), "{seen}");
    assert_eq!(
        recorded.refusal_code.as_deref(),
        Some("sender-authority-ended"),
        "{seen}"
    );
    let asked = if ending == Ending::Closed { 1 } else { 2 };
    if ending != Ending::Closed {
        // Another sender's next message is sent and answered.
        installation.say("later", assistant, "Later question").await;
        let sent = requests(&mock, "/chat", 2).await;
        assert!(sent[1]["input"].to_string().contains("Later question"));
        installation.delivery("completed").await;
    }
    // The late answer was not delivered: the person's conversation holds the
    // question and no message in reply to it.
    let told: Vec<String> = CanonicalHttpClient::open(keys[1].1.clone())
        .await
        .unwrap()
        .history(
            &installation.conversation,
            serde_json::from_value(json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap()
        .messages
        .into_iter()
        .map(|message| message.body)
        .collect();
    assert!(
        told.iter().any(|body| body == "Sender question"),
        "{told:?}"
    );
    assert!(
        !told.iter().any(|body| body == "Answer from the assistant"),
        "{told:?}"
    );
    // A restart sends nothing again.
    program.stop().await;
    if ending == Ending::Closed {
        // The program does not start with a configured route whose
        // conversation is closed, so there is no restart to observe here.
        return;
    }
    let program = Program::serve(&installation.state, Some(&mock.uri())).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(requests(&mock, "/chat", asked).await.len(), asked);
    program.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_after_the_conversation_was_closed_is_recorded_and_not_delivered() {
    the_answer_arrives_after_the_sender_s_key_ended(Ending::Closed).await;
}

/// Somebody else's key is revoked while a message is with the provider: that
/// message is answered and its answer delivered as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_s_revocation_leaves_another_sender_s_message_and_answer_alone() {
    let waited = revocation_beside_a_provider_request(Duration::from_secs(4)).await;
    assert_eq!(waited.0, 0);
    assert!(waited.1 < Duration::from_secs(1), "{:?}", waited.1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_after_the_sender_s_key_was_revoked_is_recorded_and_not_delivered() {
    the_answer_arrives_after_the_sender_s_key_ended(Ending::Revoked).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_after_the_sender_s_key_ran_out_is_recorded_and_not_delivered() {
    the_answer_arrives_after_the_sender_s_key_ended(Ending::RanOut).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_configured_sms_route_sends_only_with_consent() {
    let installation = Installation::new().await;
    let endpoints = installation
        .endpoints(&[
            (
                "person",
                &installation.person,
                EndpointTransport::Sms,
                PHONE,
                "ROUTE_TEST_SMS",
            ),
            (
                "number",
                &installation.operator_identity,
                EndpointTransport::Sms,
                NUMBER,
                "ROUTE_TEST_SMS",
            ),
        ])
        .await;
    let settings = format!(
        r#"
[provider_messages]
operator_credential_id = "{operator}"

[[provider_messages.accounts]]
connector = "telnyx"
secret_reference = "ROUTE_TEST_SMS"

[[provider_messages.endpoints]]
route_id = "person-sms"
connector = "telnyx"
transport = "sms"
endpoint_id = "{person_endpoint}"
source_endpoint_id = "{number_endpoint}"
account_credential_id = "{operator}"
secret_reference = "ROUTE_TEST_SMS"

[[provider_messages.routes]]
id = "person-sms"
connector = "telnyx"
identity_id = "{person}"
credential_id = "{credential}"
conversation_id = "{conversation}"
target = "{PHONE}"
source = "{NUMBER}"
incoming_to = ["{assistant}"]
enabled = true
"#,
        operator = installation.operator_credential,
        person_endpoint = endpoints[0],
        number_endpoint = endpoints[1],
        person = installation.person,
        credential = installation.person_credential,
        conversation = installation.conversation,
        assistant = installation.assistant_participant,
    );
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer fake-sms"))
        .and(path("/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": {"id": "sms-1"}})))
        .mount(&mock)
        .await;
    let driver: Arc<dyn Connector> = Arc::new(
        connect_connectors::Telnyx::with_reference("fake-sms", &mock.uri(), "ROUTE_TEST_SMS")
            .unwrap(),
    );
    let now = chrono::Utc::now().timestamp();
    let consent = SmsGrant {
        id: "consent".into(),
        phone: PHONE.into(),
        sender: NUMBER.into(),
        conversation_id: installation.conversation.clone(),
        purpose: "Requested local test".into(),
        consent_id: "form".into(),
        disclosure_version: "v1".into(),
        disclosure_text: "Local consent".into(),
        submitted_at: now - 400,
        approved_at: now - 300,
        expires_at: now + 3600,
    };
    // The route alone gives no right to send a text.
    let without = Enrollment(SmsGrantSnapshot {
        revision: 1,
        grants: vec![],
    });
    let server = installation
        .start(&settings, driver.clone(), Some(Arc::new(without)))
        .await
        .unwrap();
    installation
        .say("refused", &installation.person_participant, "No consent")
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    server.shutdown().await.unwrap();
    assert!(requests(&mock, "/messages", 0).await.is_empty());

    let with = Enrollment(SmsGrantSnapshot {
        revision: 2,
        grants: vec![consent],
    });
    let server = installation
        .start(&settings, driver, Some(Arc::new(with)))
        .await
        .unwrap();
    installation
        .say("allowed", &installation.person_participant, "With consent")
        .await;
    let sent = requests(&mock, "/messages", 1).await;
    server.shutdown().await.unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        (&sent[0]["to"], &sent[0]["from"]),
        (&json!(PHONE), &json!(NUMBER))
    );
    assert!(sent[0]["text"].as_str().unwrap().contains("With consent"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_configured_route_cannot_leave_its_endpoint_or_change_its_terms() {
    let installation = Installation::new().await;
    let endpoint = installation.chat_endpoint().await;
    let mock = chat_stand_in(answer()).await;
    let good = installation.chat_settings(&endpoint, ASSISTANT, "\"all\"");
    // Each route needs its own ID, a selected Endpoint and to be switched on.
    let start = good.find("[[provider_messages.routes]]").unwrap();
    let (selected, route) = good.split_at(start);
    for wrong in [
        route.replace("assistant-chat", "unlisted"),
        route.replace("\"vapi\"", "\"telnyx\""),
        route.replace("enabled = true", "enabled = false"),
        format!("{route}{route}"),
    ] {
        let refusal = installation
            .start(&format!("{selected}{wrong}"), vapi(&mock.uri()), None)
            .await
            .err()
            .unwrap();
        assert!(
            format!("{refusal:#}").contains("Message route plan"),
            "{refusal:#}"
        );
    }
    // The verified Endpoint names another assistant. The refused route keeps
    // its ID and stays switched off.
    let elsewhere =
        installation.chat_settings(&endpoint, "87654321-4321-4321-4321-210987654321", "\"all\"");
    let elsewhere = elsewhere.replace("assistant-chat", "elsewhere-chat");
    assert!(installation
        .start(&elsewhere, vapi(&mock.uri()), None)
        .await
        .is_err());
    installation
        .start(&good, vapi(&mock.uri()), None)
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let person = format!("[\"{}\"]", installation.person_participant);
    let changed = installation.chat_settings(&endpoint, ASSISTANT, &person);
    assert!(installation
        .start(&changed, vapi(&mock.uri()), None)
        .await
        .is_err());
    // The saved route still works after both refusals, also without its block.
    let server = installation
        .start(selected, vapi(&mock.uri()), None)
        .await
        .unwrap();
    installation
        .say("again", &installation.assistant_participant, "Still there?")
        .await;
    let sent = requests(&mock, "/chat", 1).await;
    server.shutdown().await.unwrap();
    assert_eq!(sent.len(), 1);
}

const PLAN: &str = r#"
operator_credential_id = "operator"

[[accounts]]
connector = "vapi"
secret_reference = "ROUTE_TEST_VAPI"

[[endpoints]]
route_id = "assistant-chat"
connector = "vapi"
transport = "vapi-chat"
endpoint_id = "endpoint"
account_credential_id = "operator"
secret_reference = "ROUTE_TEST_VAPI"
"#;
const ROUTE: &str = r#"
[[routes]]
id = "assistant-chat"
connector = "vapi"
identity_id = "assistant"
credential_id = "delegate"
conversation_id = "conversation"
target = "assistant-target"
incoming_to = "all"
enabled = true
"#;

#[test]
fn a_configuration_without_routes_still_loads() {
    let routes = |text: &str| -> usize {
        let config: CanonicalMessagesConfig = toml::from_str(text).unwrap();
        config.validate(64).unwrap();
        config.routes.len()
    };
    assert_eq!(routes(PLAN), 0);
    assert_eq!(routes(&format!("{PLAN}{ROUTE}")), 1);
    // A misspelled or missing setting is refused.
    for wrong in [
        format!("{ROUTE}owner = \"x\"\n"),
        ROUTE.replace("incoming_to = \"all\"\n", ""),
    ] {
        assert!(toml::from_str::<CanonicalMessagesConfig>(&format!("{PLAN}{wrong}")).is_err());
    }
}
