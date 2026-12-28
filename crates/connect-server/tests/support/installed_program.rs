//! The installed `connect` program on a fresh installation that its own
//! `init` made: started, stopped and started again as a real process.
#![allow(dead_code)]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalClientConfig,
};
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use tokio::io::{AsyncBufReadExt, BufReader};

pub async fn connect(arguments: &[&str]) -> std::process::Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args(arguments)
        .output()
        .await
        .unwrap()
}

pub struct Installed {
    pub temp: tempfile::TempDir,
    pub state: PathBuf,
    pub address: SocketAddr,
    pub http: SocketAddr,
    child: Option<tokio::process::Child>,
}

impl Installed {
    /// `connect init --example review-loop` in a new directory, then
    /// `connect serve`. The example gives an operator and two ordinary
    /// identities, `reviews` and `agent`, who may write to each other.
    pub async fn start() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("installation");
        let http: SocketAddr = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        };
        let made = connect(&[
            "init",
            "--directory",
            state.to_str().unwrap(),
            "--example",
            "review-loop",
            "--bind",
            "127.0.0.1:0",
            "--http-bind",
            &http.to_string(),
        ])
        .await;
        assert!(
            made.status.success(),
            "{}",
            String::from_utf8_lossy(&made.stderr)
        );
        let mut installed = Self {
            temp,
            state,
            address: http,
            http,
            child: None,
        };
        installed.serve().await;
        installed
    }

    /// Start the server process and wait for its ready line.
    pub async fn serve(&mut self) {
        assert!(self.child.is_none());
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
            .args(["serve", "--config"])
            .arg(self.state.join("server.toml"))
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let line = lines.next_line().await.unwrap().expect("serve is ready");
                if line.starts_with("ready ") {
                    return line;
                }
            }
        })
        .await
        .unwrap();
        self.address = ready
            .split_whitespace()
            .find_map(|word| word.strip_prefix("address="))
            .unwrap()
            .parse()
            .unwrap();
        child.stdout = Some(lines.into_inner().into_inner());
        self.child = Some(child);
    }

    /// End the server process with SIGTERM and wait for a clean exit.
    pub async fn stop(&mut self) {
        let mut child = self.child.take().unwrap();
        rustix::process::kill_process(
            rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap(),
            rustix::process::Signal::TERM,
        )
        .unwrap();
        let status = tokio::time::timeout(Duration::from_secs(20), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "{status:?}");
    }

    /// Tell the running server to reload its TLS pair and wait for its word.
    pub async fn reload(&mut self) -> String {
        rustix::process::kill_process(
            rustix::process::Pid::from_raw(self.pid() as i32).unwrap(),
            rustix::process::Signal::HUP,
        )
        .unwrap();
        self.reloaded().await
    }

    pub fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id().unwrap()
    }

    /// Wait for the server's word that it took a TLS pair into use.
    pub async fn reloaded(&mut self) -> String {
        let child = self.child.as_mut().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let line = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let line = lines.next_line().await.unwrap().expect("serve still runs");
                if line.contains("tls_reload") {
                    return line;
                }
            }
        })
        .await
        .unwrap();
        child.stdout = Some(lines.into_inner().into_inner());
        line
    }

    pub async fn restart(&mut self) {
        self.stop().await;
        self.serve().await;
    }

    /// The signed client file that `connect init` wrote for this name.
    pub fn signed(&self, name: &str) -> CanonicalClientConfig {
        let mut config =
            CanonicalClientConfig::load(&self.state.join(format!("{name}.toml"))).unwrap();
        config.endpoint = self.address;
        config
    }

    /// The application file that `connect init` wrote for this name.
    pub fn application(&self, name: &str) -> ApplicationClientConfig {
        ApplicationClientConfig::load(&self.state.join(format!("{name}.application.toml"))).unwrap()
    }

    /// A further identity with its own credential, made by the operator
    /// through the public administration interface. It may reach `recipients`.
    pub async fn newcomer(
        &self,
        alias: &str,
        operations: &[&str],
        recipients: &[&str],
    ) -> (String, ApplicationClientConfig) {
        use connect_protocol::provisioning::*;
        let mut operator = ApplicationClient::open(self.application("operator"))
            .await
            .unwrap();
        let ProvisioningOutcome::Identity { identity_id, .. } = operator
            .provision(ProvisioningCommand::Identity {
                operation_id: format!("newcomer-{alias}"),
                alias: alias.into(),
                kind: IdentityKind::Human,
                display_name: None,
            })
            .await
            .unwrap()
        else {
            panic!("identity")
        };
        let config = self
            .credential(
                &identity_id,
                &format!("key-{alias}"),
                operations,
                recipients,
            )
            .await;
        (identity_id, config)
    }

    /// A scoped credential for an identity, issued by the operator through
    /// the public administration interface.
    pub async fn credential(
        &self,
        identity: &str,
        operation: &str,
        operations: &[&str],
        recipients: &[&str],
    ) -> ApplicationClientConfig {
        let mut operator = ApplicationClient::open(self.application("operator"))
            .await
            .unwrap();
        let expires_at = chrono::Utc::now().timestamp() + 3600;
        let issued = operator
            .issue_scoped_credential(
                connect_client::application::credential_issuance::CredentialIssueRequest {
                    operation_id: operation.into(),
                    identity_id: identity.into(),
                    operations: operations.iter().map(|v| (*v).to_owned()).collect(),
                    recipients: recipients.iter().map(|v| (*v).to_owned()).collect(),
                    expires_at,
                },
            )
            .await
            .unwrap();
        ApplicationClientConfig {
            endpoint: self.http,
            credential: issued.credential,
            expires_at: chrono::DateTime::from_timestamp(expires_at, 0).unwrap(),
            timeout_ms: 10_000,
        }
    }
}

impl Installed {
    /// A grant for one task, issued and exported with `connect task-access`
    /// from the developer's application file. Returns the grant's ID and the
    /// holder's application file.
    pub async fn grant(
        &self,
        developer: &ApplicationClientConfig,
        task_id: &str,
        operations: Vec<connect_protocol::tasks::TaskPermission>,
        name: &str,
    ) -> (String, ApplicationClientConfig) {
        use connect_protocol::tasks::*;
        let file = self
            .state
            .join(format!("{name}-developer.application.toml"));
        if !file.exists() {
            connect_server::cli::init::private_write(
                &file,
                toml::to_string_pretty(developer).unwrap().as_bytes(),
            )
            .unwrap();
        }
        let request = TaskAccessRequest::new(TaskAccessCommand::Issue {
            request_id: name.into(),
            definition: GrantDefinition {
                task_id: task_id.into(),
                binding: InvocationBinding {
                    kind: InvocationKind::Native,
                    adapter: "earlier-gates".into(),
                    external_id: name.into(),
                },
                operations,
                expires_at: chrono::Utc::now().timestamp() + 300,
            },
        });
        let input = self.state.join(format!("{name}-request.json"));
        connect_server::cli::init::private_write(&input, &serde_json::to_vec(&request).unwrap())
            .unwrap();
        let grant = self.state.join(format!("{name}-grant.json"));
        let exported = self.state.join(format!("{name}.application.toml"));
        let http = self.http.to_string();
        let issued = connect(&[
            "task-access",
            "issue",
            "--config",
            file.to_str().unwrap(),
            "--http-address",
            &http,
            "--input",
            input.to_str().unwrap(),
            "--output",
            grant.to_str().unwrap(),
        ])
        .await;
        assert!(
            issued.status.success(),
            "{}",
            String::from_utf8_lossy(&issued.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&issued.stdout).unwrap();
        let out = connect(&[
            "task-access",
            "export-native",
            "--config",
            file.to_str().unwrap(),
            "--grant-file",
            grant.to_str().unwrap(),
            "--output",
            exported.to_str().unwrap(),
        ])
        .await;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        (
            report["grant_id"].as_str().unwrap().to_owned(),
            ApplicationClientConfig::load(&exported).unwrap(),
        )
    }

    pub async fn revoke_grant(&self, name: &str, grant_id: &str) {
        let file = self
            .state
            .join(format!("{name}-developer.application.toml"));
        let http = self.http.to_string();
        let revoked = connect(&[
            "task-access",
            "revoke",
            "--config",
            file.to_str().unwrap(),
            "--http-address",
            &http,
            "--grant-id",
            grant_id,
        ])
        .await;
        assert!(
            revoked.status.success(),
            "{}",
            String::from_utf8_lossy(&revoked.stderr)
        );
    }
}

/// What an ordinary person's credential may do, as `connect init` gives it.
pub const ORDINARY: &[&str] = &[
    "resolve",
    "create",
    "conversation.list",
    "conversation.get",
    "conversation.subscribe",
    "send",
    "history",
    "inbox",
    "operation.get",
    "health",
    "artifact_begin",
    "artifact_append",
    "artifact_finish",
    "artifact_get",
];
