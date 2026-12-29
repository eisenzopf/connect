//! A task with one registered origin and one grant, on the server that
//! `connect serve` starts. The conversation, the task and the grant are made
//! through the server's own interfaces.
#![allow(clippy::unwrap_used, dead_code)]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalHttpClient,
    conversations::CreateRequest,
    ClientConfig,
};
use connect_protocol::{tasks::*, Operation, Outcome};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;

pub struct Fixture {
    _temp: tempfile::TempDir,
    pub server: RunningCanonicalServer,
    pub owner: ClientConfig,
    pub peer: ClientConfig,
    pub conversation: String,
    pub task: TaskRecord,
    pub binding: InvocationBinding,
    pub issued: connect_service::tasks::IssuedTaskGrant,
    admin: connect_store::Actor,
}
impl Fixture {
    pub async fn start() -> Self {
        Self::start_configured(false).await
    }
    pub async fn start_configured(mcp: bool) -> Self {
        Self::start_permitted(mcp, vec![TaskPermission::History]).await
    }
    /// With `mcp`, a tool listener bound to the fixture's one origin.
    pub async fn start_permitted(mcp: bool, permissions: Vec<TaskPermission>) -> Self {
        Self::start_options(mcp, false, permissions, None, 180).await
    }
    pub async fn start_permitted_with_grant_ttl(
        permissions: Vec<TaskPermission>,
        ttl: i64,
    ) -> Self {
        Self::start_options(true, false, permissions, None, ttl).await
    }
    /// A tool listener for local grants of any registered origin.
    pub async fn start_independent() -> Self {
        Self::start_independent_with_connections(64).await
    }
    pub async fn start_independent_permitted(permissions: Vec<TaskPermission>) -> Self {
        Self::start_options(true, true, permissions, Some(64), 180).await
    }
    pub async fn start_independent_with_connections(connections: usize) -> Self {
        Self::start_options(
            true,
            true,
            vec![TaskPermission::History],
            Some(connections),
            180,
        )
        .await
    }
    pub fn directory(&self) -> &std::path::Path {
        self._temp.path()
    }
    pub fn application(&self) -> ApplicationClientConfig {
        ApplicationClientConfig {
            endpoint: self.server.http_address.unwrap(),
            credential: self.owner.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: self.owner.timeout_ms,
        }
    }
    async fn start_options(
        mcp: bool,
        independent: bool,
        permissions: Vec<TaskPermission>,
        connections: Option<usize>,
        grant_ttl: i64,
    ) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("state");
        init::initialize(&dir, true, "127.0.0.1:0".parse().unwrap()).unwrap();
        let binding = InvocationBinding {
            kind: InvocationKind::Native,
            adapter: "connect-mcp-test".into(),
            external_id: "installed-task-runner".into(),
        };
        let installed = ServerConfig::load(&dir.join("server.toml")).unwrap();
        let signing = temp.path().join("server-signing.der");
        std::fs::write(
            &signing,
            rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519)
                .unwrap()
                .serialize_der(),
        )
        .unwrap();
        let mut limits = installed.limits;
        if let Some(connections) = connections {
            limits.connections = connections;
        }
        let config = CanonicalServerConfig {
            orchestration_model: None,
            ephemeral_bootstrap_directory: None,
            https: Vec::new(),
            webrtc: None,
            network_profile: Default::default(),
            webtransport: None,
            websocket: None,
            session_reconnect_grace_seconds: 30,
            native_session_observe_owner: false,
            bind: installed.bind,
            database: installed.database,
            certificate: installed.certificate,
            private_key: installed.private_key,
            signing_key_id: "server-signing".into(),
            signing_algorithm: "EdDSA".into(),
            signing_private_key: signing,
            signing_key_not_before: chrono::Utc::now() - chrono::Duration::seconds(1),
            signing_key_expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            http_bind: Some("127.0.0.1:0".parse().unwrap()),
            mcp: mcp.then(|| connect_server::config::McpConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                binding: (!independent).then(|| binding.clone()),
            }),
            record_https: None,
            record_retention: Default::default(),
            user_assurance: Vec::new(),
            telephone: None,
            public_vapi: None,
            provider_voice: None,
            provider_messages: None,
            limits,
        };
        let server = RunningCanonicalServer::start(config).await.unwrap();
        let mut owner = ClientConfig::load(&dir.join("reviews.toml")).unwrap();
        let operator = ClientConfig::load(&dir.join("operator.toml")).unwrap();
        let admin = server.store.authenticate(&operator.credential).unwrap();
        let mut peer = ClientConfig::load(&dir.join("agent.toml")).unwrap();
        peer.endpoint = server.address;
        let mut operations = vec![
            "create",
            "resolve",
            "send",
            "history",
            "context_view",
            "inbox",
            "request_status",
            "task_create",
            "task_get",
            "task_invoke",
            "task_cancel",
            "task_grant",
        ];
        for permission in &permissions {
            if !operations.contains(&permission.required_scope()) {
                operations.push(permission.required_scope());
            }
        }
        let issued = server
            .store
            .issue(
                &owner.identity_id,
                Scope {
                    operations: operations.iter().map(|op| (*op).into()).collect(),
                    recipients: vec![peer.identity_id.clone()],
                },
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        owner.endpoint = server.address;
        owner.credential_id = issued.id;
        owner.credential = issued.token;
        let application = ApplicationClientConfig {
            endpoint: server.http_address.unwrap(),
            credential: owner.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: owner.timeout_ms,
        };
        let mut control = CanonicalHttpClient::open(application.clone())
            .await
            .unwrap();
        let mut create = CreateRequest::persistent(vec![peer.identity_id.clone()]);
        create.tenant_id = Some("tnt_default".to_owned());
        let conversation = control
            .create_conversation("mcp-conversation", create)
            .await
            .unwrap()
            .id;
        let mut client = ApplicationClient::open(application).await.unwrap();
        client
            .negotiate_tasks("connect:agent@local", Some(&conversation))
            .await
            .unwrap();
        let create = Operation::Task {
            request: Box::new(TaskRequest::new(TaskCommand::Create {
                request_id: "mcp-task".into(),
                definition: TaskDefinition {
                    conversation_id: conversation.clone(),
                    scope: TaskScope {
                        operations: permissions.clone(),
                        recipients: vec![peer.identity_id.clone()],
                        sms_enrollments: vec![],
                    },
                    expires_at: chrono::Utc::now().timestamp() + 600,
                    initiating_event_id: None,
                },
            })),
        };
        let Outcome::Task(outcome) = client.execute(create.try_into().unwrap()).await.unwrap()
        else {
            panic!("task response")
        };
        let TaskOutcome::Record(task) = *outcome else {
            panic!("task record")
        };
        server
            .service
            .register_task_binding(
                owner.credential_id.clone(),
                task.id.clone(),
                binding.clone(),
            )
            .await
            .unwrap();
        let issued = server
            .service
            .issue_task_grant(
                owner.credential_id.clone(),
                "mcp-grant".into(),
                GrantDefinition {
                    task_id: task.id.clone(),
                    binding: binding.clone(),
                    operations: permissions,
                    expires_at: chrono::Utc::now().timestamp() + grant_ttl,
                },
            )
            .await
            .unwrap();
        Self {
            _temp: temp,
            server,
            owner,
            peer,
            conversation,
            task: *task,
            binding,
            issued,
            admin,
        }
    }
    /// What the other participant reads in the task's conversation, through
    /// the server's HTTP interface with that participant's own credential.
    pub async fn peer_messages(&self) -> Vec<connect_client::canonical::payloads::MessageSend> {
        let mut peer = CanonicalHttpClient::open(ApplicationClientConfig {
            endpoint: self.server.http_address.unwrap(),
            credential: self.peer.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: self.peer.timeout_ms,
        })
        .await
        .unwrap();
        peer.history(
            &self.conversation,
            serde_json::from_value(serde_json::json!({})).unwrap(),
        )
        .await
        .unwrap()
        .messages
    }
    /// The task owner's own typed task commands over the application
    /// interface, negotiated for the task's conversation.
    pub async fn owner_tasks(&self) -> TaskClient {
        let mut client = ApplicationClient::open(self.application()).await.unwrap();
        client
            .negotiate_tasks("connect:agent@local", Some(&self.conversation))
            .await
            .unwrap();
        TaskClient(client)
    }
    /// One task command of the owner as the server itself answers it on
    /// `/v1/operations`, with the server's own refusal text.
    pub async fn owner_task_answer(
        &self,
        command: TaskCommand,
    ) -> Result<TaskOutcome, connect_protocol::Error> {
        let http = tokio::task::spawn_blocking(|| {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap()
        })
        .await
        .unwrap();
        let response: connect_protocol::Response = http
            .post(format!(
                "http://{}/v1/operations",
                self.server.http_address.unwrap()
            ))
            .bearer_auth(self.owner.credential.clone())
            .json(&Operation::Task {
                request: Box::new(TaskRequest::new(command)),
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        match response.result? {
            Outcome::Task(outcome) => Ok(*outcome),
            _ => panic!("task response"),
        }
    }
    /// One text to everybody in the task's conversation over the HTTP
    /// interface with the given credential; the answer is the message's ID.
    pub async fn send_as(
        &self,
        credential: ApplicationClientConfig,
        id: &str,
        text: &str,
    ) -> connect_client::Result<String> {
        let mut client = CanonicalHttpClient::open(credential).await?;
        Ok(client
            .send_message(
                id,
                &self.conversation,
                id,
                connect_client::MessageDraft::text_all(text),
            )
            .await?
            .message_id)
    }
    pub async fn owner_send(&self, id: &str, text: &str) -> String {
        self.send_as(self.application(), id, text).await.unwrap()
    }
    pub fn peer_application(&self) -> ApplicationClientConfig {
        ApplicationClientConfig {
            endpoint: self.server.http_address.unwrap(),
            credential: self.peer.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: self.peer.timeout_ms,
        }
    }
    /// Typed task commands of the holder of a local grant, over the
    /// application interface.
    pub async fn grant_tasks(&self, grant: &ProtectedTaskGrant) -> TaskClient {
        TaskClient(
            ApplicationClient::open(self.application().with_task_grant(grant).unwrap())
                .await
                .unwrap(),
        )
    }
    /// The other participant's typed task commands (a reply to a question)
    /// over the application interface, with that participant's credential.
    pub async fn peer_tasks(&self) -> TaskClient {
        let mut client = ApplicationClient::open(ApplicationClientConfig {
            endpoint: self.server.http_address.unwrap(),
            credential: self.peer.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: self.peer.timeout_ms,
        })
        .await
        .unwrap();
        client
            .negotiate_tasks("connect:reviews@local", Some(&self.conversation))
            .await
            .unwrap();
        TaskClient(client)
    }
    pub fn revoke_parent(&self) {
        self.server
            .store
            .revoke(&self.admin, &self.owner.credential_id)
            .unwrap();
    }
    pub async fn close(self) {
        self.server.shutdown().await.unwrap();
    }
}

pub struct TaskClient(pub ApplicationClient);
impl TaskClient {
    pub async fn task(&mut self, command: TaskCommand) -> connect_client::Result<TaskOutcome> {
        let operation = Operation::Task {
            request: Box::new(TaskRequest::new(command)),
        };
        match self.0.execute(operation.try_into().unwrap()).await? {
            Outcome::Task(outcome) => Ok(*outcome),
            _ => panic!("task response"),
        }
    }
    pub async fn close(self) {}
    pub async fn negotiate_task(&mut self, task_id: &str) -> connect_client::Result<TaskRecord> {
        self.0.negotiate_task(task_id).await
    }
}
