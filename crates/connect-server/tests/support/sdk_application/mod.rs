//! A real server with its application HTTP listener, and current SDK clients on it.
#![allow(dead_code)] // Each group uses a part of the fixture.
use connect_client::{
    application::ApplicationClientConfig,
    canonical::CanonicalClientConfig,
    sdk::{self, Certainty, ErrorKind},
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::canonical_init,
};
use std::{path::PathBuf, time::Duration};

pub mod availability;
pub mod calls;
pub mod contacts;
pub mod context;
pub mod conversations;
pub mod directory;
pub mod files;
pub mod inbox;
pub mod membership;
pub mod receipts;
pub mod tasks;
pub mod wave3;

pub struct Fixture {
    _temp: tempfile::TempDir,
    pub state: PathBuf,
    pub server: RunningCanonicalServer,
}
fn port() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}
impl Fixture {
    /// Three people: `reviews` and `agent` share the room, `operator` is outside it.
    pub async fn new() -> Self {
        let (temp, state) = Self::installation();
        Self::start(temp, state).await
    }
    /// The same three people on a restored copy of their installation, which
    /// holds a phone leg and a provider call that were sent out at the backup.
    pub async fn on_copy() -> (Self, crate::copied_calls::Held) {
        let (temp, state) = Self::installation();
        let token = |name: &str| {
            CanonicalClientConfig::load(&state.join(format!("{name}.toml")))
                .unwrap()
                .credential
        };
        let peer = CanonicalClientConfig::load(&state.join("agent.toml"))
            .unwrap()
            .identity_id;
        let held = crate::copied_calls::hold_a_leg_and_a_call_on_a_copy(
            CanonicalServerConfig::load(&state.join("server.toml")).unwrap(),
            crate::copied_calls::People {
                member: &token("reviews"),
                peer: &peer,
                operator: &token("operator"),
            },
        )
        .await;
        (Self::start(temp, state).await, held)
    }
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
    /// The same installation on a server whose operator set a larger file
    /// chunk (`limits.artifact_chunk_bytes`) than the default of 32 KiB.
    pub async fn with_chunk(bytes: u32) -> Self {
        let (temp, state) = Self::installation();
        let mut config = CanonicalServerConfig::load(&state.join("server.toml")).unwrap();
        config.limits.artifact_chunk_bytes = bytes;
        Self::start_configured(temp, state, config).await
    }
    async fn start(temp: tempfile::TempDir, state: PathBuf) -> Self {
        let config = CanonicalServerConfig::load(&state.join("server.toml")).unwrap();
        Self::start_configured(temp, state, config).await
    }
    async fn start_configured(
        temp: tempfile::TempDir,
        state: PathBuf,
        config: CanonicalServerConfig,
    ) -> Self {
        let server = RunningCanonicalServer::start(config).await.unwrap();
        Self {
            _temp: temp,
            state,
            server,
        }
    }
    pub fn control(&self, name: &str) -> CanonicalClientConfig {
        let mut control =
            CanonicalClientConfig::load(&self.state.join(format!("{name}.toml"))).unwrap();
        control.endpoint = self.server.address;
        control
    }
    pub fn identity(&self, name: &str) -> sdk::IdentityId {
        self.control(name).identity_id.parse().unwrap()
    }
    fn config(&self, name: &str, application: bool) -> sdk::ClientConfig {
        sdk::ClientConfig {
            control: self.control(name),
            tenant_id: "tnt_default".parse().unwrap(),
            native_video_feedback: false,
            application: application.then(|| {
                ApplicationClientConfig::load(&self.state.join(format!("{name}.application.toml")))
                    .unwrap()
            }),
        }
    }
    /// The current client of one person, with its application part.
    pub async fn client(&self, name: &str) -> sdk::Client {
        sdk::Client::connect_configured(self.config(name, true))
            .await
            .unwrap()
    }
    /// The same person's client without an application part.
    pub async fn client_without_application(&self, name: &str) -> sdk::Client {
        sdk::Client::connect_configured(self.config(name, false))
            .await
            .unwrap()
    }
    /// `operator` signed in with a credential that may only read Conversations:
    /// a caller without the right to anything else.
    pub async fn limited(&self) -> sdk::Client {
        let only = connect_store::Scope {
            operations: vec!["conversation.get".into()],
            recipients: vec!["*".into()],
        };
        self.scoped("operator", only).await
    }
    /// `reviews` with every right of the installation, for the operations
    /// that the example's credential is not given: tasks, invitations of
    /// other people and decisions about calls.
    pub async fn trusted(&self) -> sdk::Client {
        self.scoped("reviews", connect_store::Scope::operator())
            .await
    }
    /// One person's device signed in with a new credential of this scope.
    async fn scoped(&self, name: &str, scope: connect_store::Scope) -> sdk::Client {
        sdk::Client::connect_configured(self.scoped_config(name, scope))
            .await
            .unwrap()
    }
    /// The configuration of such a sign-in; its credential is the new one.
    pub fn scoped_config(&self, name: &str, scope: connect_store::Scope) -> sdk::ClientConfig {
        use base64::Engine as _;
        use connect_protocol::provisioning::ProvisioningCommand;
        let store = &self.server.store;
        let control = self.control(name);
        let actor = store.authenticate(&control.credential).unwrap();
        let issued = store
            .issue(&actor.identity_id, scope, actor.expires_at)
            .unwrap();
        let facts = store
            .resolve_identity_signing_key(
                &control.identity_id,
                &store.installation_id().unwrap(),
                &control.signing_key_id,
                &control.signing_algorithm,
            )
            .unwrap();
        let administrator = store
            .authenticate(&self.control("operator").credential)
            .unwrap();
        store
            .execute_provisioning(
                &administrator.credential_id,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("bind-{name}-credential"),
                    identity_id: control.identity_id.clone(),
                    credential_id: issued.id,
                    device_id: control.device_id.clone(),
                    key_id: control.signing_key_id.clone(),
                    algorithm: facts.algorithm,
                    public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD
                        .encode(facts.public_key),
                    not_before: facts.not_before,
                    expires_at: facts.expires_at,
                    expected_revision: Some(0),
                },
            )
            .unwrap();
        let mut config = self.config(name, true);
        config.control.credential = issued.token.clone();
        config.application.as_mut().unwrap().credential = issued.token;
        config
    }
    /// A room of `reviews` (who asks) and `agent`.
    pub async fn room(&self, reviews: &sdk::Client, id: &str) -> sdk::Conversation {
        reviews
            .create_conversation(
                vec![self.identity("agent")],
                sdk::ConversationPolicy::Persistent,
                change(id),
            )
            .await
            .unwrap()
            .wait(wait())
            .await
            .unwrap()
            .value
    }
}
/// Send one text to everybody in the room and wait until it is recorded.
pub async fn say(room: &sdk::Conversation, id: &str, text: &str) -> sdk::MessageId {
    let participants = room.refresh(wait()).await.unwrap().participants;
    let everybody = sdk::NonEmpty {
        first: participants[0].id.clone(),
        rest: participants[1..].iter().map(|p| p.id.clone()).collect(),
    };
    let message: sdk::MessageId = id.parse().unwrap();
    room.send(
        message.clone(),
        everybody,
        text.into(),
        change(&format!("{id}-send")),
    )
    .await
    .unwrap()
    .wait(wait())
    .await
    .unwrap();
    message
}
/// A Conversation nobody has, as the caller's handle.
pub fn nowhere(client: &sdk::Client) -> sdk::Conversation {
    client.conversation_by_id("conv_nobody_has".parse().unwrap())
}
/// The value, or a failure that shows what the server said.
#[track_caller]
pub fn ok<T>(result: sdk::Result<T>) -> T {
    match result {
        Ok(value) => value,
        Err(e) => panic!(
            "refused: {:?} {:?} {:?} {:?}",
            e.kind, e.certainty, e.problem, e.operation
        ),
    }
}
pub fn now() -> i64 {
    chrono::Utc::now().timestamp()
}
pub fn wait() -> sdk::RequestOptions {
    sdk::RequestOptions::new(Duration::from_secs(20)).unwrap()
}
/// The options of a change under the caller's saved operation ID.
pub fn change(id: &str) -> sdk::MutationOptions {
    sdk::MutationOptions {
        operation_id: id.parse().unwrap(),
        request: wait(),
        extensions: None,
    }
}
/// What the server said, as the SDK shows it: HTTP code and public reason.
pub type Said = (ErrorKind, Certainty, u64, &'static str);
pub const FORBIDDEN_READ: Said = (
    ErrorKind::Authentication,
    Certainty::ReadOnly,
    403,
    "forbidden",
);
pub const FORBIDDEN: Said = (
    ErrorKind::Authentication,
    Certainty::Refused,
    403,
    "forbidden",
);
pub const INVALID_READ: Said = (
    ErrorKind::Validation,
    Certainty::ReadOnly,
    400,
    "invalid_request",
);
pub const INVALID: Said = (
    ErrorKind::Validation,
    Certainty::Refused,
    400,
    "invalid_request",
);
pub const UNSUPPORTED_READ: Said = (
    ErrorKind::Unsupported,
    Certainty::ReadOnly,
    501,
    "unsupported_feature",
);
/// A request that the listener cut off for its size, before any handler.
pub const TOO_LARGE: Said = (
    ErrorKind::Validation,
    Certainty::Refused,
    413,
    "request_too_large",
);
pub const CONFLICT: Said = (
    ErrorKind::Conflict,
    Certainty::Refused,
    409,
    "operation_conflict",
);

/// The call was refused by the server with exactly this public problem.
#[track_caller]
pub fn refused<T: std::fmt::Debug>(result: sdk::Result<T>, said: Said) {
    let error = match result {
        Ok(value) => panic!("expected the refusal {said:?}, got {value:?}"),
        Err(error) => error,
    };
    let problem = error.problem.as_ref().map(|p| (p.code, p.reason.as_str()));
    let got = (error.kind, error.certainty, problem);
    let want = (said.0, said.1, Some((said.2, said.3)));
    assert_eq!(got, want);
    if said.1 != Certainty::ReadOnly {
        assert!(
            error.operation.is_some(),
            "a refused change names its operation"
        );
    }
}
/// The call was refused by the SDK before anything was sent.
#[track_caller]
pub fn unsent<T: std::fmt::Debug>(result: sdk::Result<T>, kind: ErrorKind, change: bool) {
    let error = match result {
        Ok(value) => panic!("expected a local {kind:?}, got {value:?}"),
        Err(error) => error,
    };
    assert!(error.problem.is_none(), "{error:?} came from the server");
    assert_eq!(
        (error.kind, error.certainty),
        (
            kind,
            if change {
                Certainty::NotSubmitted
            } else {
                Certainty::ReadOnly
            }
        )
    );
}
