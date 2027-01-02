//! An installation as `connect init` leaves it, with a contributed message
//! connector named in its `server.toml`. Everything an operator or an
//! application does goes through the installed program and the public HTTP
//! interface. The connector reaches the server only through the one start
//! function that `connect serve` calls too.
#![allow(dead_code, clippy::unwrap_used)]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig, ApplicationOperation},
    canonical::CanonicalHttpClient,
    MessageDraft, SendReceipt,
};
use connect_connector_api::Connector;
use connect_protocol::{
    credential_issuance::CredentialIssueRequest, messages::MessageAudience, provisioning::*,
    Operation, Outcome,
};
use connect_server::canonical::{
    CanonicalConnectors, CanonicalServerConfig, RunningCanonicalServer,
};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, BufReader};

pub const ROUTE: &str = "contribution";
pub const SECRET: &str = "isolated-fixture-key";

pub fn free_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// Run the installed `connect` program to its end.
pub fn connect(arguments: &[&std::ffi::OsStr]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args(arguments)
        .output()
        .unwrap()
}

/// The built host example, beside the test programs in the target directory,
/// or the one `CONNECT_TEST_CONNECTOR_HOST` names.
pub fn host_program() -> PathBuf {
    // Another build of the same example, such as a release build.
    if let Some(path) = std::env::var_os("CONNECT_TEST_CONNECTOR_HOST") {
        return PathBuf::from(path);
    }
    let tests = std::env::current_exe().unwrap();
    let path = tests
        .parent()
        .and_then(Path::parent)
        .unwrap()
        .join("examples/connector_host");
    assert!(
        path.is_file(),
        "{} is missing; build it with: cargo build -p connect-server --example connector_host",
        path.display()
    );
    path
}

/// A serving process: the installed program or the built host example.
pub struct Program {
    child: tokio::process::Child,
    pub log: PathBuf,
}
impl Program {
    /// `connect serve` on the installation's own file.
    pub async fn serve(state: &Path) -> Self {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"));
        command
            .args(["serve", "--config"])
            .arg(state.join("server.toml"));
        Self::ready(command, state).await.unwrap()
    }
    /// The host example with the template connector on the same file.
    pub async fn host(state: &Path, fixture: &Path) -> Result<Self, String> {
        let mut command = tokio::process::Command::new(host_program());
        command
            .arg("--config")
            .arg(state.join("server.toml"))
            .arg("--fixture")
            .arg(fixture);
        Self::ready(command, state).await
    }
    /// Wait for the line that names the HTTP address, or return the log of a
    /// process that ended without it.
    async fn ready(mut command: tokio::process::Command, state: &Path) -> Result<Self, String> {
        let log = state.with_extension("log");
        let mut child = command
            .env_remove("CONNECT_SECRET_REFERENCES")
            .env_remove("CONNECT_SMS_AUTHORITY_URL")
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
        if !matches!(ready, Ok(true)) {
            let _ = child.kill().await;
            return Err(std::fs::read_to_string(&log).unwrap());
        }
        // Keep draining, so the program can never block on this pipe.
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
        Ok(Self { child, log })
    }
    pub fn pid(&self) -> rustix::process::Pid {
        rustix::process::Pid::from_raw(self.child.id().unwrap() as i32).unwrap()
    }
    /// The operator's stop: one TERM signal, and the process ends cleanly.
    pub async fn stop(mut self) {
        rustix::process::kill_process(self.pid(), rustix::process::Signal::TERM).unwrap();
        let status = tokio::time::timeout(Duration::from_secs(60), self.child.wait())
            .await
            .expect("the process stops after TERM")
            .unwrap();
        assert!(
            status.success(),
            "stop was not clean: {}",
            std::fs::read_to_string(&self.log).unwrap()
        );
    }
}

/// One message of the conversation's history.
pub struct Said {
    pub id: String,
    pub body: String,
}

/// What an operator creates before naming a connector in the configuration.
pub struct Installation {
    pub temp: tempfile::TempDir,
    pub state: PathBuf,
    pub fixture: PathBuf,
    pub operator: ApplicationClientConfig,
    pub operator_identity: String,
    pub operator_credential: String,
    pub person: String,
    pub assistant: String,
    /// The route's own credential, held by the assistant Identity.
    pub assistant_credential: String,
    /// That credential's token, to read as the route's Identity reads.
    pub assistant_token: String,
    pub conversation: String,
    pub operator_participant: String,
    pub person_participant: String,
    pub assistant_participant: String,
    pub endpoint: String,
    /// The account reference the Endpoint and the settings name.
    pub reference: String,
}
impl Installation {
    /// `connect init`, then identities, a conversation, a verified connector
    /// Endpoint and the route's credential through the public interface, and
    /// last the connector's settings at the end of `server.toml`.
    pub async fn new(connector: &str) -> Self {
        Self::with_route_credential_life(connector, Duration::from_secs(600)).await
    }
    /// The same, for a connector whose manifest names another account reference.
    pub async fn with_account_reference(connector: &str, reference: &str) -> Self {
        let installation =
            Self::without_settings(connector, reference, Duration::from_secs(600)).await;
        installation.add_settings(&installation.settings(connector, ""));
        installation
    }
    /// The same, with the route's own credential ending after `life`.
    pub async fn with_route_credential_life(connector: &str, life: Duration) -> Self {
        let installation = Self::without_settings(connector, SECRET, life).await;
        installation.add_settings(&installation.settings(connector, ""));
        installation
    }
    /// The same, with the operator's line that the connector only receives.
    pub async fn receive_only(connector: &str) -> Self {
        let installation =
            Self::without_settings(connector, SECRET, Duration::from_secs(600)).await;
        installation.add_settings(&installation.settings(connector, "receive_only = true"));
        installation
    }
    /// Everything but the connector's settings in `server.toml`.
    pub async fn without_settings(connector: &str, reference: &str, life: Duration) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("installation");
        let done = connect(&[
            "init".as_ref(),
            "--directory".as_ref(),
            state.as_os_str(),
            "--example".as_ref(),
            "review-loop".as_ref(),
            "--bind".as_ref(),
            free_port().to_string().as_ref(),
            "--http-bind".as_ref(),
            free_port().to_string().as_ref(),
        ]);
        assert!(
            done.status.success(),
            "connect init: {}",
            String::from_utf8_lossy(&done.stderr)
        );
        let program = Program::serve(&state).await;
        let operator =
            ApplicationClientConfig::load(&state.join("operator.application.toml")).unwrap();
        let mut admin = ApplicationClient::open(operator.clone()).await.unwrap();
        let person = admin.resolve("connect:reviews@local").await.unwrap().id;
        let ProvisioningOutcome::Identity {
            identity_id: assistant,
            ..
        } = admin
            .provision(ProvisioningCommand::Identity {
                operation_id: "contributed-assistant".into(),
                alias: "contributed-assistant".into(),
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
            .create_conversation("contributed-room", create)
            .await
            .unwrap();
        let delegate = admin
            .issue_scoped_credential(CredentialIssueRequest {
                operation_id: "contributed-delegate".into(),
                identity_id: assistant.clone(),
                operations: vec!["send".into(), "history".into(), "context_view".into()],
                recipients: room
                    .participants
                    .iter()
                    .map(|p| p.identity_id.clone())
                    .collect(),
                expires_at: chrono::Utc::now().timestamp() + life.as_secs() as i64,
            })
            .await
            .unwrap();
        let ProvisioningOutcome::Endpoint {
            endpoint_id: endpoint,
            ..
        } = admin
            .provision(ProvisioningCommand::Endpoint {
                operation_id: "contributed-endpoint".into(),
                identity_id: assistant.clone(),
                device: DeviceSpec {
                    id: "contributed-device".into(),
                    kind: "service".into(),
                    platform: "fixture".into(),
                },
                transport: EndpointTransport::Connector,
                address: format!("connector://{connector}/fixture-peer"),
                capabilities: vec!["messaging".into()],
                secret_ref: Some(reference.into()),
            })
            .await
            .unwrap()
        else {
            panic!("endpoint")
        };
        admin
            .provision(ProvisioningCommand::VerifyEndpoint {
                operation_id: "contributed-verified".into(),
                endpoint_id: endpoint.clone(),
                expected_revision: 0,
                evidence_ref: "isolated-fixture-backend".into(),
            })
            .await
            .unwrap();
        drop(admin);
        program.stop().await;
        let participant = |identity: &str| {
            room.participants
                .iter()
                .find(|p| p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone()
        };
        Self {
            fixture: temp.path().join("provider.json"),
            temp,
            operator,
            operator_participant: participant(&delegate.issuer_identity_id),
            operator_identity: delegate.issuer_identity_id.clone(),
            operator_credential: delegate.issuer_credential_id.clone(),
            person_participant: participant(&person),
            assistant_participant: participant(&assistant),
            person,
            assistant,
            assistant_credential: delegate.credential_id.clone(),
            assistant_token: delegate.credential.clone(),
            conversation: room.id,
            endpoint,
            state,
            reference: reference.into(),
        }
    }
    /// The operator's lines for one contributed connector: its account (with
    /// any further `account_line`), the Endpoint it serves and the route into
    /// the conversation.
    pub fn settings(&self, connector: &str, account_line: &str) -> String {
        format!(
            r#"
[provider_messages]
operator_credential_id = "{operator}"

[[provider_messages.accounts]]
connector = "{connector}"
secret_reference = "{reference}"
{account_line}

[[provider_messages.endpoints]]
route_id = "{ROUTE}"
connector = "{connector}"
transport = "connector"
endpoint_id = "{endpoint}"
account_credential_id = "{operator}"
secret_reference = "{reference}"

[[provider_messages.routes]]
id = "{ROUTE}"
connector = "{connector}"
identity_id = "{identity}"
credential_id = "{credential}"
conversation_id = "{conversation}"
target = "fixture-peer"
incoming_to = "all"
enabled = true
"#,
            operator = self.operator_credential,
            reference = self.reference,
            endpoint = self.endpoint,
            identity = self.assistant,
            credential = self.assistant_credential,
            conversation = self.conversation,
        )
    }
    pub fn add_settings(&self, settings: &str) {
        let file = self.state.join("server.toml");
        let mut text = std::fs::read_to_string(&file).unwrap();
        text.push_str(settings);
        std::fs::write(file, text).unwrap();
    }
    /// Start today's server in this process from the installation's file, with
    /// the given connectors: the two calls inside `serve_canonical`, without
    /// its wait for a signal.
    pub async fn start(
        &self,
        drivers: Vec<Arc<dyn Connector>>,
    ) -> anyhow::Result<RunningCanonicalServer> {
        let config = CanonicalServerConfig::load(&self.state.join("server.toml"))?;
        RunningCanonicalServer::start_with_connectors(
            config,
            CanonicalConnectors {
                messages: Some(drivers),
                ..Default::default()
            },
        )
        .await
    }
    pub async fn client(&self) -> CanonicalHttpClient {
        CanonicalHttpClient::open(self.operator.clone())
            .await
            .unwrap()
    }
    pub async fn application(&self) -> ApplicationClient {
        ApplicationClient::open(self.operator.clone())
            .await
            .unwrap()
    }
    /// The operator says `text` to everybody in the conversation. A repeat
    /// with the same name is the same request and has the same receipt.
    pub async fn say(&self, name: &str, text: &str) -> SendReceipt {
        self.client()
            .await
            .send_message(
                name,
                &self.conversation,
                &format!("{name}-message"),
                MessageDraft::text(MessageAudience::all(), text),
            )
            .await
            .unwrap()
    }
    /// One application operation with the operator's credential.
    pub async fn request(&self, operation: Operation) -> Outcome {
        let mut application = self.application().await;
        if matches!(operation, Operation::Task { .. }) {
            // A client asks for the task profile before its first task request.
            application
                .negotiate_tasks("connect:reviews@local", Some(&self.conversation))
                .await
                .unwrap();
        }
        application
            .execute(ApplicationOperation::try_from(operation).unwrap())
            .await
            .unwrap()
    }
    /// The inbox of the holder of `credential`.
    pub async fn inbox_for(&self, credential: &str) -> Vec<connect_protocol::Event> {
        let mut config = self.operator.clone();
        config.credential = credential.into();
        let page = ApplicationClient::open(config)
            .await
            .unwrap()
            .execute(
                ApplicationOperation::try_from(Operation::Inbox {
                    cursor: None,
                    limit: 100,
                    wait_ms: 0,
                })
                .unwrap(),
            )
            .await
            .unwrap();
        match page {
            Outcome::Inbox { events, .. } => events,
            other => panic!("inbox: {other:?}"),
        }
    }
    /// Every delivery by `connector` in the conversation: its job and state.
    pub async fn deliveries(&self, connector: &str) -> Vec<(String, String)> {
        let result = self
            .application()
            .await
            .execute(
                ApplicationOperation::try_from(Operation::ContextDeliveries {
                    conversation_id: self.conversation.clone(),
                    before: None,
                    limit: 100,
                })
                .unwrap(),
            )
            .await
            .unwrap();
        let Outcome::ContextDeliveries(page) = result else {
            panic!("deliveries")
        };
        page.deliveries
            .into_iter()
            .filter(|v| v.provider == connector)
            .map(|v| {
                (
                    v.id.strip_prefix("provider-job:").unwrap().to_owned(),
                    v.state,
                )
            })
            .collect()
    }
    /// Wait until a delivery that `wanted` accepts exists and return its job.
    pub async fn delivery_where(
        &self,
        connector: &str,
        wanted: impl Fn(&str, &str) -> bool,
    ) -> String {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some((job, _)) = self
                    .deliveries(connector)
                    .await
                    .into_iter()
                    .find(|(job, state)| wanted(job, state))
                {
                    return job;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no such delivery by {connector}"))
    }
    /// Wait until a delivery by `connector` has `state` and return its job.
    pub async fn delivery(&self, connector: &str, state: &str) -> String {
        self.delivery_where(connector, |_, found| found == state)
            .await
    }
    /// The conversation's messages as the holder of `credential` reads them.
    pub async fn messages_for(&self, credential: &str) -> Vec<Said> {
        let mut config = self.operator.clone();
        config.credential = credential.into();
        let mut client = CanonicalHttpClient::open(config).await.unwrap();
        let until = tokio::time::Instant::now() + Duration::from_secs(20);
        let page = loop {
            match client
                .history(
                    &self.conversation,
                    serde_json::from_value(serde_json::json!({"limit": 100})).unwrap(),
                )
                .await
            {
                // The conversation is being written just now (the delivery
                // worker saves a result). Asking again is what the answer asks
                // for; every other refusal is final.
                Err(connect_client::ClientError::Application(busy))
                    if busy.code == "authority-busy" && tokio::time::Instant::now() < until =>
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                read => break read.unwrap(),
            }
        };
        page.messages
            .into_iter()
            .map(|m| Said {
                id: m.msg_id.as_str().to_owned(),
                body: m.body,
            })
            .collect()
    }
    /// The conversation's messages, as the operator reads them.
    pub async fn messages(&self) -> Vec<Said> {
        self.messages_for(&self.operator.credential).await
    }
    pub async fn bodies(&self) -> Vec<String> {
        self.messages().await.into_iter().map(|m| m.body).collect()
    }
    /// Wait for a message whose body holds every one of `parts`.
    pub async fn wait_for_body(&self, parts: &[&str]) -> String {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(body) = self
                    .bodies()
                    .await
                    .into_iter()
                    .find(|b| parts.iter().all(|part| b.contains(part)))
                {
                    return body;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no message with {parts:?}"))
    }
}
