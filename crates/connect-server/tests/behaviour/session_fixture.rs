//! Shared setup for the B3 Session lifecycle behaviour tests (create, accept, end).
//!
//! Everything a test observes goes through the public canonical HTTP SDK
//! (`CanonicalHttpClient`). The server is the production canonical listener.
//! The only server-side calls are operator administration (issue and revoke a
//! credential), which stand in for an operator console; no test reads or
//! writes a table, installs a fault trigger, or names a table.
#![allow(dead_code, clippy::unwrap_used)]
use connect_client::{
    application::ApplicationClientConfig, canonical::CommandScope, events::SnapshotItem,
    ClientConfig,
};
pub use connect_client::{
    canonical::CanonicalHttpClient,
    session_control::{Action, ControlOutcome, Request, SessionView},
    ClientError,
};
pub use connect_protocol::Outcome;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use serde_json::{json, Value};

pub const AUDIO: &str = "g.711-mu";

/// One identity's ordinary (non-admin) bearer credential.
#[derive(Clone)]
pub struct Party {
    pub identity_id: String,
    pub credential_id: String,
    pub token: String,
}

pub struct SessionFixture {
    temp: tempfile::TempDir,
    config: CanonicalServerConfig,
    pub server: RunningCanonicalServer,
    admin_token: String,
    /// The installation operator: an administrator, not a Conversation member.
    pub admin: Party,
    /// Conversation creator and Session initiator.
    pub owner: Party,
    /// Invited Conversation member who accepts.
    pub peer: Party,
}

fn signing(path: &std::path::Path) -> Vec<u8> {
    let pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    std::fs::write(path, pair.serialize_der()).unwrap();
    pair.public_key_raw().to_vec()
}

/// The application error code a public client surfaced, or the transport class.
pub fn code(error: &ClientError) -> String {
    match error {
        ClientError::Application(e) => e.code.clone(),
        other => format!("client:{other:?}"),
    }
}

pub fn request(cid: &str, sid: &str, id: &str, revision: Option<u64>, action: Action) -> Request {
    Request {
        operation_id: id.into(),
        conversation_id: cid.into(),
        session_id: sid.into(),
        by_participant: None,
        expected_revision: revision,
        action,
    }
}

pub fn invite_action(participants: Vec<String>) -> Action {
    Action::Invite {
        participants,
        medium: "voice".into(),
        intent: "call".into(),
        capabilities: json!({"audio":[AUDIO]}),
    }
}

pub fn accept_action() -> Action {
    Action::Accept {
        capabilities: json!({"audio":[AUDIO]}),
    }
}

pub fn end_action(reason: &str) -> Action {
    Action::End {
        reason_code: 1000,
        reason: reason.into(),
    }
}

pub fn control(outcome: &Outcome) -> &ControlOutcome {
    match outcome {
        Outcome::SessionControl(value) => value,
        _ => panic!("Session control outcome expected"),
    }
}

impl SessionFixture {
    pub async fn start() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("state");
        init::initialize(&state, true, "127.0.0.1:0".parse().unwrap()).unwrap();
        let old = ServerConfig::load(&state.join("server.toml")).unwrap();
        let private = temp.path().join("server-signing.der");
        let public = signing(&private);
        std::fs::write(temp.path().join("server-signing.pub"), public).unwrap();
        let config = CanonicalServerConfig {
            ephemeral_bootstrap_directory: None,
            https: Vec::new(),
            webrtc: None,
            network_profile: Default::default(),
            webtransport: None,
            websocket: None,
            session_reconnect_grace_seconds: 30,
            native_session_observe_owner: false,
            bind: old.bind,
            database: old.database,
            certificate: old.certificate.clone(),
            private_key: old.private_key,
            signing_key_id: "behaviour-server".into(),
            signing_algorithm: "EdDSA".into(),
            signing_private_key: private,
            signing_key_not_before: chrono::Utc::now() - chrono::Duration::seconds(1),
            signing_key_expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            http_bind: Some("127.0.0.1:0".parse().unwrap()),
            mcp: None,
            record_https: None,
            record_retention: Default::default(),
            user_assurance: Vec::new(),
            telephone: None,
            public_vapi: None,
            provider_voice: None,
            provider_messages: None,
            limits: old.limits,
        };
        let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
        let owner_id = ClientConfig::load(&state.join("reviews.toml"))
            .unwrap()
            .identity_id;
        let peer_id = ClientConfig::load(&state.join("agent.toml"))
            .unwrap()
            .identity_id;
        let operator = ClientConfig::load(&state.join("operator.toml")).unwrap();
        let admin_token = operator.credential.clone();
        let admin = Party {
            identity_id: operator.identity_id,
            credential_id: operator.credential_id,
            token: operator.credential,
        };
        let mut f = Self {
            temp,
            config,
            server,
            admin_token,
            admin,
            owner: Party {
                identity_id: owner_id,
                credential_id: String::new(),
                token: String::new(),
            },
            peer: Party {
                identity_id: peer_id,
                credential_id: String::new(),
                token: String::new(),
            },
        };
        f.owner = f.issue(&f.owner.identity_id.clone(), f.collaboration());
        f.peer = f.issue(&f.peer.identity_id.clone(), f.collaboration());
        f
    }

    /// Ordinary authority between the two fixture identities.
    pub fn collaboration(&self) -> Scope {
        Scope::collaboration(vec!["*".into()])
    }

    /// Operator issuance of an ordinary credential (operator console stand-in).
    pub fn issue(&self, identity_id: &str, scope: Scope) -> Party {
        let key = self
            .server
            .store
            .issue(identity_id, scope, chrono::Utc::now().timestamp() + 3600)
            .unwrap();
        Party {
            identity_id: identity_id.into(),
            credential_id: key.id,
            token: key.token,
        }
    }

    /// The same identity with one named capability withheld.
    pub fn without(&self, party: &Party, operation: &str) -> Party {
        let mut scope = self.collaboration();
        scope.operations.retain(|o| o != operation);
        self.issue(&party.identity_id, scope)
    }

    /// Operator revocation of an ordinary credential.
    pub fn revoke(&self, party: &Party) {
        let admin = self.server.store.authenticate(&self.admin_token).unwrap();
        self.server
            .store
            .revoke(&admin, &party.credential_id)
            .unwrap();
    }

    pub async fn client(&self, party: &Party) -> CanonicalHttpClient {
        CanonicalHttpClient::open(ApplicationClientConfig {
            endpoint: self.server.http_address.unwrap(),
            credential: party.token.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 10_000,
        })
        .await
        .unwrap()
    }

    /// The named application API SDK (HTTP `/v1/operations`) as `party`.
    pub async fn app(&self, party: &Party) -> connect_client::application::ApplicationClient {
        connect_client::application::ApplicationClient::open(ApplicationClientConfig {
            endpoint: self.server.http_address.unwrap(),
            credential: party.token.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 10_000,
        })
        .await
        .unwrap()
    }

    /// A fresh identity with ordinary authority that belongs to no Conversation.
    pub fn outsider(&self, alias: &str) -> Party {
        let identity = self.server.store.create_identity(alias).unwrap();
        self.issue(&identity.id, self.collaboration())
    }

    /// Create a persistent Conversation with both parties. Returns the
    /// Conversation ID and the owner's and peer's Participant IDs.
    pub async fn room(&self, name: &str) -> (String, String, String) {
        let mut owner = self.client(&self.owner).await;
        let mut input = connect_client::conversations::CreateRequest::persistent(vec![self
            .peer
            .identity_id
            .clone()]);
        input.tenant_id = Some("tnt_default".into());
        let room = owner.create_conversation(name, input).await.unwrap();
        let pid = |identity: &str| {
            room.participants
                .iter()
                .find(|p| p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone()
        };
        (
            room.id.clone(),
            pid(&self.owner.identity_id),
            pid(&self.peer.identity_id),
        )
    }

    /// Create a persistent Conversation with the owner and `members`.
    /// Returns the Conversation ID and Participant IDs keyed by identity.
    pub async fn room_of(
        &self,
        name: &str,
        members: &[&Party],
    ) -> (String, std::collections::BTreeMap<String, String>) {
        let mut owner = self.client(&self.owner).await;
        let mut input = connect_client::conversations::CreateRequest::persistent(
            members.iter().map(|p| p.identity_id.clone()).collect(),
        );
        input.tenant_id = Some("tnt_default".into());
        let room = owner.create_conversation(name, input).await.unwrap();
        let pids = room
            .participants
            .iter()
            .map(|p| (p.identity_id.clone(), p.participant_id.clone()))
            .collect();
        (room.id, pids)
    }

    /// The owner invites the peer into a new voice Session `sid` of a new room.
    pub async fn invited(&self, name: &str) -> Call {
        let (cid, owner_pid, peer_pid) = self.room(&format!("{name}-room")).await;
        let sid = format!("{name}-session");
        let mut invite = request(
            &cid,
            &sid,
            &format!("{name}-invite"),
            None,
            invite_action(vec![peer_pid.clone()]),
        );
        invite.by_participant = Some(owner_pid.clone());
        let mut owner = self.client(&self.owner).await;
        let invited = owner.session_command(invite.clone()).await.unwrap();
        assert_eq!(control(&invited).session.state, "invited");
        Call {
            cid,
            sid,
            owner_pid,
            peer_pid,
            invite,
            invited,
        }
    }

    /// As `invited`, then the peer accepts. Returns the accept request/outcome.
    pub async fn accepted(&self, name: &str) -> (Call, Request, Outcome) {
        let call = self.invited(name).await;
        let accept = call.accept_request(&format!("{name}-accept"));
        let mut peer = self.client(&self.peer).await;
        let outcome = peer.session_command(accept.clone()).await.unwrap();
        assert_eq!(control(&outcome).session.state, "accepted");
        (call, accept, outcome)
    }

    /// Stop the listener and start it again on the same durable installation.
    /// Existing client connections are dropped; callers reopen (rejoin).
    pub async fn restart(mut self) -> Self {
        self.server.shutdown().await.unwrap();
        self.server = RunningCanonicalServer::start(self.config.clone())
            .await
            .unwrap();
        self
    }

    pub async fn close(self) {
        self.server.shutdown().await.unwrap();
    }
}

/// One two-party Session set up by the fixture.
pub struct Call {
    pub cid: String,
    pub sid: String,
    pub owner_pid: String,
    pub peer_pid: String,
    pub invite: Request,
    pub invited: Outcome,
}
impl Call {
    pub fn accept_request(&self, id: &str) -> Request {
        let mut accept = request(&self.cid, &self.sid, id, Some(0), accept_action());
        accept.by_participant = Some(self.peer_pid.clone());
        accept
    }
    pub fn end_request(&self, id: &str, revision: u64) -> Request {
        request(
            &self.cid,
            &self.sid,
            id,
            Some(revision),
            end_action("behaviour end"),
        )
    }
}

/// Current Session view as an authorized client sees it, if visible.
pub async fn session_view(
    client: &mut CanonicalHttpClient,
    cid: &str,
    sid: &str,
) -> Option<SessionView> {
    let snapshot = client
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    snapshot
        .items
        .into_iter()
        .filter_map(|item| serde_json::from_value::<SnapshotItem>(item).ok())
        .find_map(|item| match item {
            SnapshotItem::Session(s) if s.id == sid => Some(s),
            _ => None,
        })
}

/// Session-participant appearances (participant ID, state) for one Session.
pub async fn appearances(
    client: &mut CanonicalHttpClient,
    cid: &str,
    sid: &str,
) -> Vec<(String, String)> {
    let snapshot = client
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let mut out: Vec<_> = snapshot
        .items
        .into_iter()
        .filter_map(|item| serde_json::from_value::<SnapshotItem>(item).ok())
        .filter_map(|item| match item {
            SnapshotItem::SessionParticipant(p) if p.session_id == sid => {
                Some((p.participant_id, p.state))
            }
            _ => None,
        })
        .collect();
    out.sort();
    out
}

/// The durable status of a logical operation as the public SDK reports it.
pub async fn operation_state(
    client: &mut CanonicalHttpClient,
    cid: &str,
    sid: &str,
    id: &str,
) -> Result<(Value, Option<Value>), ClientError> {
    let update = client
        .operation_get(
            id,
            CommandScope {
                conversation_id: Some(cid.into()),
                session_id: Some(sid.into()),
                ..Default::default()
            },
        )
        .await?;
    Ok((serde_json::to_value(update.state).unwrap(), update.result))
}

/// Execute one named application operation through the public HTTP SDK.
pub async fn app_execute(
    client: &mut connect_client::application::ApplicationClient,
    operation: connect_protocol::Operation,
) -> Result<Outcome, ClientError> {
    client
        .execute(connect_client::application::ApplicationOperation::try_from(
            operation,
        )?)
        .await
}

/// The Conversation's current membership revision as `reader` sees it.
pub async fn membership_revision(f: &SessionFixture, reader: &Party, cid: &str) -> u64 {
    let mut app = f.app(reader).await;
    match app_execute(
        &mut app,
        connect_protocol::Operation::MembershipSnapshot {
            conversation_id: cid.into(),
        },
    )
    .await
    .unwrap()
    {
        Outcome::MembershipSnapshot(s) => s.revision,
        other => panic!("membership snapshot expected, got {other:?}"),
    }
}

/// Remove a participant through the canonical SDK as `actor`, asserting the
/// Conversation's current membership revision (read by the owner).
pub async fn remove(
    f: &SessionFixture,
    actor: &Party,
    cid: &str,
    pid: &str,
    id: &str,
) -> Result<connect_client::membership::MembershipOutcome, String> {
    let revision = membership_revision(f, &f.owner, cid).await;
    remove_at(f, actor, cid, pid, id, revision).await
}

/// Remove under an explicit expected revision. A retry of a lost result
/// resends the original request, including its original revision.
pub async fn remove_at(
    f: &SessionFixture,
    actor: &Party,
    cid: &str,
    pid: &str,
    id: &str,
    revision: u64,
) -> Result<connect_client::membership::MembershipOutcome, String> {
    let mut client = f.client(actor).await;
    let payload = serde_json::from_value(json!({
        "type":"conversation.participant.remove",
        "payload":{"participant_id":pid,"reason":"behaviour revoke"}
    }))
    .unwrap();
    client
        .participant_change(cid, id, Some(revision), payload)
        .await
        .map_err(|e| code(&e))
}
