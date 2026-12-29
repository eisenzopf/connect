//! An agent with one ordinary key uses the tool listener of the installed
//! program: `connect init`, `[mcp]` in its server.toml, `connect serve`.
//!
//! Each test carries sentences that gate 4 recorded for the ordinary agent
//! key (docs/evidence/gate-4/agent-default-authority.json and
//! agent-context-default.json). The sentence is quoted above its test.
#![allow(clippy::unwrap_used)]
#[path = "support/installed_program.rs"]
mod installed_program;
#[path = "support/agent_mcp_client.rs"]
mod mcp;
#[path = "support/mcp_operations.rs"]
mod operations;
use connect_client::application::{ApplicationClient, ApplicationClientConfig};
use connect_protocol::{provisioning::*, Outcome};
use installed_program::Installed;
use rmcp::model::CallToolResult;
use serde_json::{json, Value};
use std::{net::SocketAddr, time::Duration};

/// What the agent's one ordinary key may do: talk, read, files, calls and
/// optional task tracking. No administration.
const AGENT: &[&str] = &[
    "resolve",
    "create",
    "conversation.list",
    "conversation.get",
    "conversation.subscribe",
    "send",
    "history",
    "inbox",
    "operation.get",
    "close",
    "health",
    "provider_status",
    "context_view",
    "availability_set",
    "availability_get",
    "artifact_begin",
    "artifact_append",
    "artifact_finish",
    "artifact_get",
    "artifact_delete",
    "session.invite",
    "session.accept",
    "session.reject",
    "session.cancel",
    "session.end",
    "session_get",
    "task_create",
    "task_get",
    "task_list",
    "task_transition",
    "task_invoke",
    "task_inbox",
    "task_wait",
    "task_recall",
    "task_effect_get",
    "task_cancel",
];

struct Key {
    id: String,
    token: String,
}

struct Home {
    installed: Installed,
    tools: SocketAddr,
    reviews: String,
    agent: String,
}

impl Home {
    /// A fresh installation whose server.toml also opens the tool listener.
    async fn start() -> Self {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut installed = Installed::start().await;
        installed.stop().await;
        let tools = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let path = installed.state.join("server.toml");
        let mut settings = std::fs::read_to_string(&path).unwrap();
        settings.push_str(&format!("\n[mcp]\nbind = \"{tools}\"\n"));
        std::fs::write(&path, settings).unwrap();
        installed.serve().await;
        let reviews = installed.signed("reviews").identity_id;
        let agent = installed.signed("agent").identity_id;
        Self {
            installed,
            tools,
            reviews,
            agent,
        }
    }

    async fn operator(&self) -> ApplicationClient {
        ApplicationClient::open(self.installed.application("operator"))
            .await
            .unwrap()
    }

    /// The operator issues a key through the public administration interface.
    async fn key(
        &self,
        identity: &str,
        name: &str,
        operations: &[&str],
        to: &[&str],
        seconds: i64,
    ) -> Key {
        let issued = self
            .operator()
            .await
            .issue_scoped_credential(
                connect_client::application::credential_issuance::CredentialIssueRequest {
                    operation_id: name.into(),
                    identity_id: identity.into(),
                    operations: operations.iter().map(|v| (*v).to_owned()).collect(),
                    recipients: to.iter().map(|v| (*v).to_owned()).collect(),
                    expires_at: chrono::Utc::now().timestamp() + seconds,
                },
            )
            .await
            .unwrap();
        Key {
            id: issued.credential_id,
            token: issued.credential,
        }
    }

    async fn agent_key(&self) -> Key {
        self.key(&self.agent, "agent-key", AGENT, &[&self.reviews], 3600)
            .await
    }

    async fn peer_key(&self) -> Key {
        self.key(&self.reviews, "peer-key", AGENT, &[&self.agent], 3600)
            .await
    }

    async fn revoke(&self, key: &Key) {
        self.operator()
            .await
            .provision(ProvisioningCommand::RevokeCredential {
                operation_id: format!("revoke-{}", key.id),
                credential_id: key.id.clone(),
            })
            .await
            .unwrap();
    }

    async fn client(&self, key: &Key) -> mcp::Client {
        mcp::client(self.tools, &key.token).await
    }

    /// Another door than the tool listener: the HTTP interface with a key.
    async fn http(&self, key: &Key) -> connect_client::canonical::CanonicalHttpClient {
        connect_client::canonical::CanonicalHttpClient::open(ApplicationClientConfig {
            endpoint: self.installed.http,
            credential: key.token.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(30),
            timeout_ms: 10_000,
        })
        .await
        .unwrap()
    }

    /// The three requests an agent host makes, sent bare so that the status
    /// of each is seen.
    async fn bare(&self, token: &str, header: Option<&str>, call: &Value) -> Vec<u16> {
        let http = mcp::http().await;
        let mut statuses = Vec::new();
        for body in [
            mcp::initialize(),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":call}),
        ] {
            let mut request = http
                .post(format!("http://{}/mcp", self.tools))
                .bearer_auth(token)
                .header("accept", "application/json, text/event-stream");
            if let Some(name) = header {
                request = request.header(name, "claimed-provider-resource");
            }
            statuses.push(request.json(&body).send().await.unwrap().status().as_u16());
        }
        statuses
    }
}

fn canonical(result: CallToolResult) -> Value {
    assert_ne!(
        result.is_error,
        Some(true),
        "{:?}",
        result.structured_content
    );
    let value = result.structured_content.unwrap();
    assert_eq!(value["kind"], "canonical");
    assert_eq!(value["status"], 200);
    value
}

fn envelopes<'a>(value: &'a Value, kind: &str) -> Vec<&'a Value> {
    value["data"]["envelopes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|envelope| envelope["type"] == kind)
        .collect()
}

fn refusal(result: CallToolResult) -> u64 {
    assert_eq!(result.is_error, Some(true));
    result.structured_content.unwrap()["status"]
        .as_u64()
        .unwrap()
}

fn draft(id: &str, body: &str) -> Value {
    let mut draft = connect_client::MessageDraft::text_all(body);
    draft.msg_id = Some(id.into());
    serde_json::to_value(draft).unwrap()
}

fn create_input(operation: &str, with: &[&str]) -> Value {
    json!({"operation_id":operation,"payload":{"tenant_id":"tnt_default","policy":"persistent",
        "initial_participants":with.iter().map(|id| json!({"identity_id":id,"role":"participant"})).collect::<Vec<_>>()}})
}

async fn create(client: &mcp::Client, operation: &str, with: &[&str]) -> String {
    let created = canonical(
        mcp::call(
            client,
            "connect_conversation_create",
            create_input(operation, with),
        )
        .await,
    );
    envelopes(&created, "ack")[0]["payload"]["details"]["conversation"]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn send_input(cid: &str, id: &str, body: &str) -> Value {
    json!({"conversation_id":cid,"operation_id":id,"payload":draft(id, body)})
}

/// Send one message; the answer's receipt is returned.
async fn say(client: &mcp::Client, cid: &str, id: &str, body: &str) -> Value {
    let sent =
        canonical(mcp::call(client, "connect_message_send", send_input(cid, id, body)).await);
    envelopes(&sent, "ack")[0]["payload"]["details"].clone()
}

/// All messages of a conversation as (message ID, body) through the tools.
async fn told(client: &mcp::Client, cid: &str) -> Vec<(String, String)> {
    let mut all = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..32 {
        let mut payload = json!({"limit":100});
        if let Some(cursor) = &cursor {
            payload["cursor"] = json!(cursor);
        }
        let page = canonical(
            mcp::call(
                client,
                "connect_message_history",
                json!({"conversation_id":cid,"payload":payload}),
            )
            .await,
        );
        for message in envelopes(&page, "message.send") {
            all.push((
                message["payload"]["msg_id"].as_str().unwrap().to_owned(),
                message["payload"]["body"].as_str().unwrap().to_owned(),
            ));
        }
        let next = envelopes(&page, "ack")[0]["payload"]["next_cursor"]
            .as_str()
            .map(str::to_owned);
        if next.is_none() {
            return all;
        }
        assert_ne!(next, cursor, "the history cursor moves on");
        cursor = next;
    }
    panic!("history did not end")
}

/// The same conversation read through the HTTP interface.
async fn told_over_http(home: &Home, key: &Key, cid: &str) -> Vec<(String, String)> {
    let mut http = home.http(key).await;
    http.history(cid, serde_json::from_value(json!({"limit":100})).unwrap())
        .await
        .unwrap()
        .messages
        .into_iter()
        .map(|message| (message.msg_id.as_str().to_owned(), message.body))
        .collect()
}

fn context(result: CallToolResult) -> connect_protocol::ContextView {
    let Outcome::ContextView(view) = mcp::outcome(result) else {
        panic!("context view")
    };
    view
}

/// "Normal inspection reports current identity/mode/expiry and named tools
/// without plaintext, admin controls or caller identity selectors; revocation
/// denies inspection."
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inspection_names_the_key_its_tools_and_no_secret_and_ends_with_the_key() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let client = home.client(&key).await;
    let result = mcp::call(&client, "connect_inspect", json!({})).await;
    assert_ne!(result.is_error, Some(true));
    let report = result.structured_content.unwrap();
    assert_eq!(report["kind"], "identity_access");
    let data = &report["data"];
    assert_eq!(data["access_mode"], "identity");
    assert_eq!(data["identity_id"], home.agent);
    assert_eq!(data["credential_id"], key.id);
    let expires = data["expires_at"].as_i64().unwrap();
    let now = chrono::Utc::now().timestamp();
    assert!(expires > now + 3000 && expires <= now + 3600);
    let operations = data["operations"].as_array().unwrap();
    assert!(operations.iter().any(|operation| operation == "send"));
    assert!(operations
        .iter()
        .all(|operation| !matches!(operation.as_str(), Some("*" | "admin" | "task_grant"))));
    let listed = client
        .list_all_tools()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| tool.name.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    let named = data["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool.as_str().unwrap().to_owned())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(named, listed, "inspection names exactly the listed tools");
    for tool in [
        "connect_message_send",
        "connect_conversation_create",
        "connect_context_view",
        "connect_inbox",
    ] {
        assert!(named.contains(tool), "{tool}");
    }
    for tool in [
        "connect_issue",
        "connect_create_identity",
        "connect_task_grant",
        "connect_provider_config",
        "connect_send",
        "connect_create",
        "connect_history",
    ] {
        assert!(!named.contains(tool), "{tool}");
    }
    let text = serde_json::to_string(&report).unwrap();
    let operator = home.installed.application("operator").credential;
    for secret in [&key.token, &peer.token, &operator] {
        assert!(!text.contains(secret.as_str()));
    }
    assert!(!text.contains(home.installed.state.to_str().unwrap()));
    mcp::invalid(
        &client,
        "connect_inspect",
        json!({"identity_id":home.reviews}),
    )
    .await;
    home.revoke(&key).await;
    assert_eq!(
        home.bare(
            &key.token,
            None,
            &json!({"name":"connect_inspect","arguments":{}})
        )
        .await,
        [401, 401, 401]
    );
    let _ = client.cancel().await;
}

/// "Revoked/actually expired regular keys receive HTTP 401 on discovery and
/// receipt replay. Revoked native replay is unauthorized." The peer is not
/// affected and exactly the accepted message is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_key_is_refused_at_discovery_replay_and_new_work_and_the_peer_goes_on() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let client = home.client(&key).await;
    let cid = create(&client, "revocation-room", &[&home.reviews]).await;
    say(
        &client,
        &cid,
        "accepted-before-revoke",
        "Keep exactly this accepted message.",
    )
    .await;
    // The key works on this connection: it lists its tools and reads.
    assert!(!client.list_all_tools().await.unwrap().is_empty());
    context(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":10}),
        )
        .await,
    );
    let mut other_door = home.http(&key).await;
    home.revoke(&key).await;
    // Refused at once on the connection that worked a moment ago, then on new ones.
    refused_on_its_open_connection(&client, &cid).await;
    let replay = send_input(
        &cid,
        "accepted-before-revoke",
        "Keep exactly this accepted message.",
    );
    assert_eq!(
        home.bare(
            &key.token,
            None,
            &json!({"name":"connect_message_send","arguments":replay})
        )
        .await,
        [401, 401, 401],
        "discovery and the replay of the accepted send"
    );
    let new = send_input(&cid, "new-after-revoke", "Must not be written.");
    assert_eq!(
        home.bare(
            &key.token,
            None,
            &json!({"name":"connect_message_send","arguments":new})
        )
        .await[2],
        401
    );
    // The same key at the other door: the replay and new work are refused.
    for (operation, body) in [
        (
            "accepted-before-revoke",
            "Keep exactly this accepted message.",
        ),
        ("new-after-revoke-http", "Must not be written."),
    ] {
        let refused = other_door
            .send_message(
                operation,
                &cid,
                operation,
                connect_client::MessageDraft::text_all(body),
            )
            .await;
        assert!(
            matches!(&refused, Err(connect_client::ClientError::Application(error)) if error.code == "unauthorized"),
            "{operation}: {:?}",
            refused.err()
        );
    }
    let peer_client = home.client(&peer).await;
    assert_eq!(
        told(&peer_client, &cid).await,
        [(
            "accepted-before-revoke".to_owned(),
            "Keep exactly this accepted message.".to_owned()
        )]
    );
    say(
        &peer_client,
        &cid,
        "unaffected-peer",
        "The peer remains independently authorized.",
    )
    .await;
    assert_eq!(told_over_http(&home, &peer, &cid).await.len(), 2);
    peer_client.cancel().await.unwrap();
    let _ = client.cancel().await;
}

/// A key that is still valid loses a right after it used it: its identity is
/// removed from the conversation. The next read and the next message are
/// refused, on the connection that worked and on a new one; the key itself
/// still lists its tools.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_living_key_removed_from_a_conversation_is_refused_there_on_its_open_connection() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let mut manager = AGENT.to_vec();
    manager.push("conversation.participant.remove");
    let peer = home
        .key(&home.reviews, "manager-key", &manager, &[&home.agent], 3600)
        .await;
    let owner = home.client(&peer).await;
    let client = home.client(&key).await;
    let cid = create(&owner, "removal-room", &[&home.agent]).await;
    say(&owner, &cid, "before-removal", "Said while both were in.").await;
    // The agent's key works here: it reads and it writes.
    let read = json!({"conversation_id":cid,"limit":10});
    context(mcp::call(&client, "connect_context_view", read.clone()).await);
    say(&client, &cid, "agent-before-removal", "The agent was in.").await;
    let seen = canonical(
        mcp::call(
            &owner,
            "connect_conversation_get",
            json!({"conversation_id":cid,"payload":{}}),
        )
        .await,
    );
    let member = member_of(&seen, &home.agent).unwrap_or_else(|| panic!("{seen}"));
    let revision = revision_of(&seen).unwrap_or_else(|| panic!("{seen}"));
    let removed = mcp::call(
        &owner,
        "connect_conversation_participant_remove",
        json!({"operation_id":"remove-the-agent","conversation_id":cid,
            "expected_revision":revision,
            "payload":{"participant_id":member,"reason":"left the review"}}),
    )
    .await;
    assert_ne!(removed.is_error, Some(true), "{removed:?} after {seen}");
    for door in [&client, &home.client(&key).await] {
        // The key itself lives on.
        assert!(!door.list_all_tools().await.unwrap().is_empty());
        for refused in [
            mcp::call(door, "connect_context_view", read.clone()).await,
            mcp::call(
                door,
                "connect_message_send",
                send_input(&cid, "after-removal", "Must not be written."),
            )
            .await,
        ] {
            assert_eq!(refused.is_error, Some(true), "{refused:?}");
            let told = refused.structured_content.clone().unwrap_or_default();
            assert!(
                matches!(told["status"].as_u64(), Some(403 | 404))
                    || matches!(told["code"].as_str(), Some("forbidden" | "not-found")),
                "{refused:?}"
            );
        }
    }
    let kept: Vec<String> = told(&owner, &cid).await.into_iter().map(|m| m.1).collect();
    assert_eq!(kept, ["Said while both were in.", "The agent was in."]);
    // Elsewhere the key goes on working.
    let other = create(&client, "another-room", &[&home.reviews]).await;
    say(&client, &other, "elsewhere", "Still allowed here.").await;
}

/// The participant ID a conversation's answer gives for an identity.
fn member_of(value: &Value, identity: &str) -> Option<String> {
    match value {
        Value::Object(map) => {
            if map.get("identity_id").and_then(Value::as_str) == Some(identity) {
                if let Some(id) = map.get("participant_id").and_then(Value::as_str) {
                    return Some(id.to_owned());
                }
            }
            map.values().find_map(|v| member_of(v, identity))
        }
        Value::Array(items) => items.iter().find_map(|v| member_of(v, identity)),
        _ => None,
    }
}

/// The conversation's revision in its answer.
fn revision_of(value: &Value) -> Option<u64> {
    match value {
        Value::Object(map) => map
            .get("revision")
            .and_then(Value::as_u64)
            .or_else(|| map.values().find_map(revision_of)),
        Value::Array(items) => items.iter().find_map(revision_of),
        _ => None,
    }
}

/// The connection that worked before is refused now: listing, and a call.
async fn refused_on_its_open_connection(client: &mcp::Client, cid: &str) {
    assert!(client.list_all_tools().await.is_err());
    assert!(client
        .call_tool(mcp::params(
            "connect_context_view",
            json!({"conversation_id":cid,"limit":10})
        ))
        .await
        .is_err());
    assert!(client
        .call_tool(mcp::params(
            "connect_message_send",
            send_input(cid, "on-the-open-connection", "Must not be written.")
        ))
        .await
        .is_err());
}

/// "Revoked/actually expired regular keys receive HTTP 401 on discovery and
/// receipt replay." The key here really runs out; nobody revokes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_that_ran_out_is_refused_at_discovery_and_replay() {
    let home = Home::start().await;
    let peer = home.peer_key().await;
    let short = home
        .key(&home.agent, "short-key", AGENT, &[&home.reviews], 6)
        .await;
    let expires = chrono::Utc::now().timestamp() + 6;
    let client = home.client(&short).await;
    let cid = create(&client, "expiry-room", &[&home.reviews]).await;
    say(
        &client,
        &cid,
        "accepted-before-expiry",
        "Accepted under the ordinary key.",
    )
    .await;
    assert!(!client.list_all_tools().await.unwrap().is_empty());
    context(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":10}),
        )
        .await,
    );
    let mut other_door = home.http(&short).await;
    while chrono::Utc::now().timestamp() <= expires {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Refused on the connection that worked before the key's end, then on new ones.
    refused_on_its_open_connection(&client, &cid).await;
    let replay = send_input(
        &cid,
        "accepted-before-expiry",
        "Accepted under the ordinary key.",
    );
    assert_eq!(
        home.bare(
            &short.token,
            None,
            &json!({"name":"connect_message_send","arguments":replay})
        )
        .await,
        [401, 401, 401]
    );
    assert!(other_door
        .send_message(
            "accepted-before-expiry",
            &cid,
            "accepted-before-expiry",
            connect_client::MessageDraft::text_all("Accepted under the ordinary key."),
        )
        .await
        .is_err());
    assert_eq!(told_over_http(&home, &peer, &cid).await.len(), 1);
    let _ = client.cancel().await;
}

/// "The same ordinary key creates and communicates in two conversations
/// through MCP and native QUIC, preserves exact receipts after server
/// restart, denies changing a logical request into another conversation".
/// The second door today is the HTTP interface.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_key_talks_in_two_conversations_and_keeps_its_receipts_over_a_restart() {
    let mut home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let client = home.client(&key).await;
    let rooms = [
        create(&client, "redwood-room", &[&home.reviews]).await,
        create(&client, "courier-room", &[&home.reviews]).await,
    ];
    assert_ne!(rooms[0], rooms[1]);
    assert_eq!(
        create(&client, "redwood-room", &[&home.reviews]).await,
        rooms[0],
        "the repeated creation is the same conversation"
    );
    let said = [
        (
            "redwood-window",
            "Redwood delivery is Friday at 11:45; code MESA-8421.",
        ),
        (
            "courier-decision",
            "Courier pickup is Tuesday at 09:30; code LAKE-6172.",
        ),
    ];
    let mut receipts = Vec::new();
    for (cid, (id, body)) in rooms.iter().zip(said) {
        let receipt = say(&client, cid, id, body).await;
        assert_eq!(receipt["kind"], "accepted");
        assert_eq!(receipt["data"]["conversation_id"], *cid);
        assert_eq!(say(&client, cid, id, body).await, receipt);
        let view = context(
            mcp::call(
                &client,
                "connect_context_view",
                json!({"conversation_id":cid,"limit":100}),
            )
            .await,
        );
        assert_eq!(view.conversation_id, *cid);
        assert_eq!(view.items.len(), 1);
        assert!(
            view.items[0].source_id == id
                && view.items[0].actor_id == home.agent
                && view.items[0].body == body
        );
        receipts.push(receipt);
    }
    let moved = mcp::call(
        &client,
        "connect_message_send",
        send_input(
            &rooms[1],
            "redwood-window",
            "A retry must not move the message.",
        ),
    )
    .await;
    assert_eq!(
        refusal(moved),
        409,
        "a request cannot move to another conversation"
    );
    client.cancel().await.unwrap();
    home.installed.restart().await;
    let client = home.client(&key).await;
    for ((cid, (id, body)), receipt) in rooms.iter().zip(said).zip(receipts) {
        assert_eq!(
            say(&client, cid, id, body).await,
            receipt,
            "the same receipt after the restart"
        );
        let status = canonical(
            mcp::call(
                &client,
                "connect_operation_get",
                json!({"conversation_id":cid,"payload":{"operation_id":id}}),
            )
            .await,
        );
        let record = &envelopes(&status, "operation.updated")[0]["payload"];
        assert_eq!(record["state"], "completed");
        assert_eq!(record["result"], receipt);
        assert_eq!(
            told_over_http(&home, &peer, cid).await,
            [(id.to_owned(), body.to_owned())]
        );
    }
    client.cancel().await.unwrap();
}

/// "receives independent contact": somebody else starts the conversation,
/// the agent sees it in its inbox and answers without any task or grant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn contact_that_somebody_else_started_is_seen_and_answered_without_a_task() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let client = home.client(&key).await;
    let peer_client = home.client(&peer).await;
    let cid = create(&peer_client, "independent-incoming", &[&home.agent]).await;
    say(
        &peer_client,
        &cid,
        "contact-fact",
        "Use Friday 11:45 and the source code MESA-8421.",
    )
    .await;
    let Outcome::Inbox { events, cursor } =
        mcp::outcome(mcp::call(&client, "connect_inbox", json!({"limit":100,"wait_ms":0})).await)
    else {
        panic!("inbox")
    };
    assert!(events.iter().any(|event| event.conversation_id == cid
        && event
            .message
            .as_ref()
            .is_some_and(|message| message.id == "contact-fact")));
    let view = context(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":100}),
        )
        .await,
    );
    let source = view
        .items
        .iter()
        .find(|item| item.source_id == "contact-fact")
        .unwrap();
    assert_eq!(source.actor_id, home.reviews);
    assert!(source.body.contains("Friday 11:45") && source.body.contains("MESA-8421"));
    let answer = format!(
        "Confirmed Friday 11:45 with MESA-8421. Source: {}.",
        source.source_id
    );
    say(&client, &cid, "incoming-answer", &answer).await;
    assert!(matches!(
        mcp::outcome(
            mcp::call(
                &client,
                "connect_inbox",
                json!({"cursor":cursor,"limit":100,"wait_ms":0})
            )
            .await
        ),
        Outcome::Inbox { .. }
    ));
    assert_eq!(
        told_over_http(&home, &peer, &cid)
            .await
            .iter()
            .filter(|(_, body)| *body == answer)
            .count(),
        1
    );
    let tools = client.list_all_tools().await.unwrap();
    assert!(tools.iter().all(|tool| tool.name != "connect_task_grant"));
    peer_client.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

/// "recovers an old sourced fact beyond the recent context projection."
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_fact_outside_the_recent_context_is_found_in_the_history() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let client = home.client(&key).await;
    let peer_client = home.client(&peer).await;
    let cid = create(&peer_client, "retained-history", &[&home.agent]).await;
    say(
        &peer_client,
        &cid,
        "old-decision",
        "The approved finish is cobalt-7391.",
    )
    .await;
    for index in 0..80 {
        say(
            &peer_client,
            &cid,
            &format!("later-{index}"),
            &format!("Later update {index}: {}", "x".repeat(1200)),
        )
        .await;
    }
    let recent = context(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":100}),
        )
        .await,
    );
    assert!(recent.omitted > 0);
    assert!(recent
        .items
        .iter()
        .all(|item| item.source_id != "old-decision"));
    let all = told(&client, &cid).await;
    assert_eq!(all.len(), 81);
    let source = all.iter().find(|(id, _)| id == "old-decision").unwrap();
    assert_eq!(source.1, "The approved finish is cobalt-7391.");
    let answer = format!("Use cobalt-7391, based on source {}.", source.0);
    say(&client, &cid, "retained-answer", &answer).await;
    assert_eq!(
        told(&peer_client, &cid)
            .await
            .iter()
            .filter(|(_, body)| *body == answer)
            .count(),
        1
    );
    peer_client.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

/// "Ordinary tool discovery exposes an optional integer limit defaulting to
/// 30; history pagination still requires its limit." "An independently seeded
/// 35-message conversation returns the same 30 attributed context items and 5
/// omissions with omitted MCP limit, explicit MCP limit 30" and through the
/// other door. "Explicit limits 1 and 100 retain their behavior. Explicit 0,
/// 101, negative, null and string limits return MCP argument rejection."
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_without_a_limit_gives_thirty_items_and_bad_limits_are_refused() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let client = home.client(&key).await;
    let peer_client = home.client(&peer).await;
    let catalog = client.list_all_tools().await.unwrap();
    let schema = &catalog
        .iter()
        .find(|tool| tool.name == "connect_context_view")
        .unwrap()
        .input_schema;
    assert!(!schema["required"]
        .as_array()
        .unwrap()
        .contains(&json!("limit")));
    assert_eq!(schema["properties"]["limit"]["default"], 30);
    let cid = create(&peer_client, "context-default-room", &[&home.agent]).await;
    for index in 0..35 {
        say(
            &peer_client,
            &cid,
            &format!("context-fact-{index}"),
            &format!("Review fact {index}: source attribution remains available."),
        )
        .await;
    }
    let implicit = mcp::outcome(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid}),
        )
        .await,
    );
    let explicit = mcp::outcome(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":30}),
        )
        .await,
    );
    assert_eq!(implicit, explicit);
    let mut application = ApplicationClient::open(ApplicationClientConfig {
        endpoint: home.installed.http,
        credential: key.token.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(30),
        timeout_ms: 10_000,
    })
    .await
    .unwrap();
    let other_door = application
        .execute(
            connect_protocol::Operation::ContextView {
                conversation_id: cid.clone(),
                limit: 30,
            }
            .try_into()
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        other_door, implicit,
        "the HTTP interface gives the same view"
    );
    let Outcome::ContextView(view) = implicit else {
        panic!("context view")
    };
    assert_eq!(view.items.len(), 30);
    assert_eq!(view.omitted, 5);
    assert!(view.items.iter().all(|item| item.actor_id == home.reviews));
    assert!(view
        .items
        .iter()
        .any(|item| item.source_id == "context-fact-34"));
    assert!(view
        .items
        .iter()
        .all(|item| item.source_id != "context-fact-0"));
    for (limit, expected) in [(1, 1), (100, 35)] {
        let view = context(
            mcp::call(
                &client,
                "connect_context_view",
                json!({"conversation_id":cid,"limit":limit}),
            )
            .await,
        );
        assert_eq!(view.items.len(), expected);
    }
    for limit in [json!(0), json!(101), json!(-1), json!(null), json!("30")] {
        mcp::invalid(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":limit}),
        )
        .await;
    }
    // The convenience belongs to the tool only: the operation itself needs it.
    assert!(serde_json::from_value::<connect_protocol::Operation>(
        json!({"op":"context_view","conversation_id":cid})
    )
    .is_err());
    peer_client.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

/// A further identity that nobody in the installation may write to.
async fn outsider(home: &Home) -> (String, Key) {
    let ProvisioningOutcome::Identity { identity_id, .. } = home
        .operator()
        .await
        .provision(ProvisioningCommand::Identity {
            operation_id: "outsider".into(),
            alias: "outsider".into(),
            kind: IdentityKind::Human,
            display_name: None,
        })
        .await
        .unwrap()
    else {
        panic!("identity")
    };
    let key = home
        .key(&identity_id, "outsider-key", AGENT, &[&identity_id], 3600)
        .await;
    (identity_id, key)
}

mod tracked {
    //! Optional task tracking through the tools, as an agent host uses it.
    use super::mcp;
    use connect_client::tasks::*;
    use connect_protocol::Outcome;
    use serde_json::json;

    pub const CONSUME: &str = "connect_task_consume_reply";

    pub fn task(outcome: Outcome) -> TaskOutcome {
        let Outcome::Task(outcome) = outcome else {
            panic!("task answer")
        };
        *outcome
    }

    pub fn record(outcome: Outcome) -> TaskRecord {
        let TaskOutcome::Record(record) = task(outcome) else {
            panic!("task record")
        };
        *record
    }

    pub async fn create(client: &mcp::Client, conversation: &str, id: &str) -> TaskRecord {
        record(mcp::outcome(
            mcp::call(
                client,
                "connect_task_create",
                json!({"request_id":id,"conversation_id":conversation}),
            )
            .await,
        ))
    }

    /// Ask a tracked question; the ID of its message is returned.
    pub async fn question(client: &mcp::Client, record: &TaskRecord, id: &str) -> String {
        let TaskOutcome::Tool(TaskToolResult::Pending {
            effect_id: Some(effect),
            ..
        }) = task(mcp::outcome(
            mcp::call(
                client,
                "connect_task_send",
                json!({"request_id":id,"task_id":record.id,"step_id":id,
                    "conversation_id":record.conversation_id,
                    "message":connect_protocol::messages::MessageDraft::text_all("Please review the retained facts."),
                    "wait_for_reply":true}),
            )
            .await,
        ))
        else {
            panic!("a question that waits")
        };
        let TaskOutcome::Effect(effect) = task(mcp::outcome(
            mcp::call(
                client,
                "connect_effect_status",
                json!({"task_id":record.id,"effect_id":effect}),
            )
            .await,
        )) else {
            panic!("effect")
        };
        let Outcome::Accepted { message_id, .. } = *effect.outcome.unwrap() else {
            panic!("the question's message")
        };
        message_id
    }

    pub async fn status(client: &mcp::Client, record: &TaskRecord) -> TaskRecord {
        self::record(mcp::outcome(
            mcp::call(client, "connect_task_status", json!({"task_id":record.id})).await,
        ))
    }

    pub async fn journal(client: &mcp::Client, record: &TaskRecord) -> Vec<TaskEvent> {
        let mut after = None;
        let mut all = Vec::new();
        for _ in 0..64 {
            let TaskOutcome::Inbox { events, next } = task(mcp::outcome(
                mcp::call(
                    client,
                    "connect_task_wait",
                    json!({"task_id":record.id,"limit":100,"wait_ms":0,"after":after}),
                )
                .await,
            )) else {
                panic!("task journal")
            };
            if events.is_empty() {
                return all;
            }
            assert_ne!(next, after, "the journal cursor moves on");
            after = next;
            all.extend(events);
        }
        panic!("the journal did not end")
    }
}

/// What the owner of tracked work may do besides talking.
const OWNER: &[&str] = &[
    "resolve",
    "create",
    "conversation.list",
    "conversation.get",
    "send",
    "history",
    "inbox",
    "operation.get",
    "context_view",
    "task_create",
    "task_get",
    "task_cancel",
    "task_transition",
    "task_replies",
    "task_assign_reply",
    "task_consume_reply",
    "task_invoke",
    "task_inbox",
    "task_wait",
    "task_recall",
    "task_effect_get",
];

/// "Foreign conversation/task inspection, foreign cancellation and ceiling
/// widening are denied; closed schemas reject actor/grant selectors and
/// invalid shapes; provider call/chat/session headers cannot authenticate as
/// ordinary identity authority."
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_key_cannot_reach_foreign_conversations_tasks_or_claim_other_authority() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let (stranger, stranger_key) = outsider(&home).await;
    let client = home.client(&key).await;
    let foreign = home.client(&stranger_key).await;
    let room = create(&foreign, "private-foreign-room", &[]).await;
    say(
        &foreign,
        &room,
        "foreign-secret",
        "Foreign context must not leak.",
    )
    .await;
    let task = tracked::create(&foreign, &room, "foreign-task").await;
    let denied = mcp::call(
        &client,
        "connect_message_history",
        json!({"conversation_id":room,"payload":{"limit":100}}),
    )
    .await;
    assert!(matches!(refusal(denied), 403 | 404));
    let denied = mcp::call(
        &client,
        "connect_context_view",
        json!({"conversation_id":room,"limit":100}),
    )
    .await;
    assert_eq!(mcp::error(denied).code, "forbidden");
    let denied = mcp::call(&client, "connect_task_status", json!({"task_id":task.id})).await;
    assert_eq!(mcp::error(denied).code, "forbidden");
    let denied = mcp::call(
        &client,
        "connect_task_cancel",
        json!({"request_id":"foreign-cancel","task_id":task.id,"reason":"Do not touch foreign work"}),
    )
    .await;
    assert_eq!(mcp::error(denied).code, "forbidden");
    assert_eq!(
        tracked::status(&foreign, &task).await.state,
        connect_client::tasks::TaskState::Ready,
        "the foreign task is untouched"
    );
    let allowed = create(&client, "allowed-room", &[&home.reviews]).await;
    let denied = mcp::call(
        &client,
        "connect_task_create",
        json!({"request_id":"foreign-ceiling","conversation_id":allowed,
            "operations":["send"],"recipients":[stranger]}),
    )
    .await;
    assert_eq!(mcp::error(denied).code, "forbidden");
    mcp::invalid(
        &client,
        "connect_task_create",
        json!({"request_id":"admin-ceiling","conversation_id":allowed,
            "operations":["admin"],"recipients":[home.reviews]}),
    )
    .await;
    for (name, value) in [
        ("owner_id", json!(stranger)),
        ("actor", json!(stranger)),
        ("credential_id", json!(stranger_key.id)),
        (
            "binding",
            json!({"kind":"provider_call","external_id":"claimed-call"}),
        ),
        ("task_id", json!(task.id)),
    ] {
        let mut input = send_input(&allowed, "malformed", "Must not be sent.");
        input[name] = value;
        mcp::invalid(&client, "connect_message_send", input).await;
    }
    let mut input = send_input(&allowed, "bad-selector", "Must not be sent.");
    input["conversation_id"] = json!(17);
    mcp::invalid(&client, "connect_message_send", input).await;
    for header in ["x-call-id", "x-chat-id", "x-session-id"] {
        assert_eq!(
            home.bare(
                &key.token,
                Some(header),
                &json!({"name":"connect_inspect","arguments":{}})
            )
            .await,
            [401, 401, 401],
            "{header} gives no provider authority"
        );
    }
    assert_eq!(
        home.bare(
            &key.token,
            None,
            &json!({"name":"connect_inspect","arguments":{}})
        )
        .await[0],
        200,
        "the same key without such a header is admitted"
    );
    let catalog = client.list_all_tools().await.unwrap();
    for name in [
        "connect_issue",
        "connect_create_identity",
        "connect_task_grant",
        "connect_provider_config",
    ] {
        assert!(catalog.iter().all(|tool| tool.name != name));
    }
    let answer = mcp::call(
        &client,
        "connect_context_view",
        json!({"conversation_id":allowed,"limit":100}),
    )
    .await;
    let text = serde_json::to_string(&answer).unwrap();
    let operator = home.installed.application("operator").credential;
    for secret in [&key.token, &peer.token, &stranger_key.token, &operator] {
        assert!(!text.contains(secret.as_str()));
    }
    assert!(!text.contains("Foreign context must not leak."));
    assert!(context(answer).items.is_empty());
    assert!(
        told(&client, &allowed).await.is_empty(),
        "no refused message was written"
    );
    foreign.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

/// "Normal task creation needs only request/conversation IDs and derives
/// current bounded defaults atomically; exact retry returns the same record.
/// Tracked send/reply/wait/cancel work without an invocation grant, a
/// send-only recipient answers a verified question exactly once, wrong
/// question/conversation references and unpaired scope are denied, and task
/// cancellation leaves ordinary conversation messaging usable."
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracked_work_needs_no_grant_and_a_send_only_recipient_answers_once() {
    use connect_client::tasks::*;
    let home = Home::start().await;
    let key = home.agent_key().await;
    let client = home.client(&key).await;
    let cid = create(&client, "optional-task-room", &[&home.reviews]).await;
    let record = tracked::create(&client, &cid, "optional-tracking").await;
    assert_eq!(record.owner_id, home.agent);
    assert_eq!(record.conversation_id, cid);
    assert_eq!(record.scope.recipients, vec![home.reviews.clone()]);
    assert!(record.scope.operations.contains(&TaskPermission::Send));
    assert!(record
        .scope
        .operations
        .contains(&TaskPermission::TaskCancel));
    assert!(record.scope.sms_enrollments.is_empty());
    let now = chrono::Utc::now().timestamp();
    assert!(record.expires_at <= now + 3600 && record.expires_at > now + 300);
    assert_eq!(
        tracked::create(&client, &cid, "optional-tracking").await,
        record
    );
    // The other door reads the same record.
    let mut application = ApplicationClient::open(ApplicationClientConfig {
        endpoint: home.installed.http,
        credential: key.token.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(30),
        timeout_ms: 10_000,
    })
    .await
    .unwrap();
    assert_eq!(
        application.negotiate_task(&record.id).await.unwrap(),
        record
    );
    let question = tracked::question(&client, &record, "optional-question").await;
    for unpaired in [
        json!({"request_id":"unpaired-scope","conversation_id":cid,"operations":["send"]}),
        json!({"request_id":"unpaired-recipient","conversation_id":cid,"recipients":[home.reviews]}),
    ] {
        mcp::invalid(&client, "connect_task_create", unpaired).await;
    }
    // The recipient holds a key that may only talk: no task permission at all.
    let send_only = home
        .key(
            &home.reviews,
            "send-only",
            &[
                "resolve",
                "send",
                "history",
                "inbox",
                "operation.get",
                "create",
            ],
            &[&home.agent],
            3600,
        )
        .await;
    let recipient = home.client(&send_only).await;
    let catalog = recipient.list_all_tools().await.unwrap();
    assert!(catalog.iter().any(|tool| tool.name == "connect_reply"));
    assert!(catalog
        .iter()
        .all(|tool| tool.name != "connect_task_create"));
    let reply = json!({"request_id":"recipient-confirmation","conversation_id":cid,
        "reply_to":question,"body":"Thursday is confirmed."});
    let accepted = mcp::outcome(mcp::call(&recipient, "connect_reply", reply.clone()).await);
    assert!(
        matches!(tracked::task(accepted.clone()), TaskOutcome::ReplyAccepted { reply, .. }
            if reply.task_id.as_deref() == Some(record.id.as_str()) && !reply.consumed)
    );
    assert_eq!(
        mcp::outcome(mcp::call(&recipient, "connect_reply", reply).await),
        accepted
    );
    let unknown = mcp::call(
        &recipient,
        "connect_reply",
        json!({"request_id":"unknown-reply","conversation_id":cid,
            "reply_to":"not-a-delivered-question","body":"Do not assign."}),
    )
    .await;
    assert_eq!(mcp::error(unknown).code, "forbidden");
    let other = create(&recipient, "other-reply-room", &[&home.agent]).await;
    let wrong = mcp::call(
        &recipient,
        "connect_reply",
        json!({"request_id":"wrong-room-reply","conversation_id":other,
            "reply_to":question,"body":"Do not assign across conversations."}),
    )
    .await;
    assert_eq!(mcp::error(wrong).code, "forbidden");
    let replies = tracked::journal(&client, &record)
        .await
        .into_iter()
        .filter(|event| {
            matches!(&event.data, TaskEventData::Reply(reply)
            if reply.reply_to.as_deref() == Some(question.as_str()))
        })
        .count();
    assert_eq!(replies, 1, "the answer sent twice is one reply");
    let cancel =
        json!({"request_id":"optional-cancel","task_id":record.id,"reason":"Stop tracked work"});
    for _ in 0..2 {
        assert_eq!(
            tracked::record(mcp::outcome(
                mcp::call(&client, "connect_task_cancel", cancel.clone()).await
            ))
            .state,
            TaskState::Cancelled
        );
    }
    say(
        &client,
        &cid,
        "after-task-cancel",
        "Continue communicating without tracked work.",
    )
    .await;
    assert_eq!(told(&recipient, &cid).await.len(), 3);
    recipient.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

fn reply_input(task: &connect_client::tasks::TaskRecord, question: &str, index: u32) -> Value {
    json!({"request_id":format!("reply-{index}"),"conversation_id":task.conversation_id,
        "reply_to":question,"body":format!("Review answer {index}")})
}

fn accepted_reply(result: CallToolResult) -> connect_client::tasks::TaskReply {
    let connect_client::tasks::TaskOutcome::ReplyAccepted { reply, .. } =
        tracked::task(mcp::outcome(result))
    else {
        panic!("an accepted reply")
    };
    reply
}

/// Gate 4 recorded for A4-13 and A5-02 that a reply is consumed explicitly:
/// consuming one frees inbox capacity, an exact repeat gives the first answer
/// also after a restart, and a changed repeat, a stale revision and a second
/// consumption are refused by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consuming_a_reply_frees_capacity_and_repeats_exactly_over_a_restart() {
    use connect_client::tasks::*;
    let mut home = Home::start().await;
    let owner = home
        .key(&home.agent, "owner-key", OWNER, &[&home.reviews], 3600)
        .await;
    let peer = home.peer_key().await;
    let client = home.client(&owner).await;
    let peer_client = home.client(&peer).await;
    let cid = create(&client, "consume-capacity-room", &[&home.reviews]).await;
    let task = tracked::create(&client, &cid, "consume-capacity-task").await;
    let question = tracked::question(&client, &task, "consume-capacity-question").await;
    let first = accepted_reply(
        mcp::call(
            &peer_client,
            "connect_reply",
            reply_input(&task, &question, 0),
        )
        .await,
    );
    assert!(!first.consumed);
    for index in 1..MAX_TASK_INBOX_EVENTS {
        assert_eq!(
            accepted_reply(
                mcp::call(
                    &peer_client,
                    "connect_reply",
                    reply_input(&task, &question, index)
                )
                .await
            )
            .task_id
            .as_deref(),
            Some(task.id.as_str())
        );
    }
    let overflow = mcp::call(
        &peer_client,
        "connect_reply",
        reply_input(&task, &question, MAX_TASK_INBOX_EVENTS),
    )
    .await;
    assert_eq!(mcp::error(overflow).code, "capacity-exceeded");
    let current = tracked::status(&client, &task).await;
    let stale = json!({"request_id":"consume-stale-revision","task_id":task.id,
        "event_id":first.event_id,"expected_revision":current.revision + 7});
    assert_eq!(
        mcp::error(mcp::call(&client, tracked::CONSUME, stale).await).code,
        "task-state-conflict"
    );
    assert_eq!(tracked::status(&client, &task).await, current);
    let input = json!({"request_id":"consume-one-reply","task_id":task.id,
        "event_id":first.event_id,"expected_revision":current.revision});
    let consumed = mcp::outcome(mcp::call(&client, tracked::CONSUME, input.clone()).await);
    assert_eq!(
        tracked::record(consumed.clone()).revision,
        current.revision + 1
    );
    let admitted = mcp::call(
        &peer_client,
        "connect_reply",
        reply_input(&task, &question, MAX_TASK_INBOX_EVENTS),
    )
    .await;
    let admitted_value = admitted.structured_content.clone();
    let admitted = accepted_reply(admitted);
    assert_eq!(admitted.task_id.as_deref(), Some(task.id.as_str()));
    assert_eq!(
        mcp::outcome(mcp::call(&client, tracked::CONSUME, input.clone()).await),
        consumed
    );
    let mut changed = input.clone();
    changed["event_id"] = json!(admitted.event_id);
    assert_eq!(
        mcp::error(mcp::call(&client, tracked::CONSUME, changed).await).code,
        "request-conflict"
    );
    let live = tracked::status(&client, &task).await;
    let again = json!({"request_id":"consume-again","task_id":task.id,
        "event_id":first.event_id,"expected_revision":live.revision});
    assert_eq!(
        mcp::error(mcp::call(&client, tracked::CONSUME, again).await).code,
        "reply-consumed"
    );
    peer_client.cancel().await.unwrap();
    client.cancel().await.unwrap();
    home.installed.restart().await;
    let client = home.client(&owner).await;
    let peer_client = home.client(&peer).await;
    assert_eq!(
        mcp::outcome(mcp::call(&client, tracked::CONSUME, input.clone()).await),
        consumed
    );
    assert_eq!(
        mcp::call(
            &peer_client,
            "connect_reply",
            reply_input(&task, &question, MAX_TASK_INBOX_EVENTS)
        )
        .await
        .structured_content,
        admitted_value
    );
    let consumed_once = tracked::journal(&client, &task)
        .await
        .iter()
        .filter(|event| {
            matches!(&event.data,
            TaskEventData::Reply(reply) if reply.consumed && reply.event_id == first.event_id)
        })
        .count();
    assert_eq!(consumed_once, 1);
    tracked::record(mcp::outcome(
        mcp::call(
            &client,
            "connect_task_cancel",
            json!({"task_id":task.id,"request_id":"consume-task-cancel"}),
        )
        .await,
    ));
    assert_eq!(
        mcp::error(mcp::call(&client, tracked::CONSUME, input).await).code,
        "forbidden"
    );
    peer_client.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

/// The second consumption sentence of gate 4: the tool has a closed schema,
/// is hidden from a key without the permission, and holds to the current
/// owner and to the task the reply belongs to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consuming_holds_to_its_schema_the_current_owner_and_the_reply_s_task() {
    let home = Home::start().await;
    let owner = home
        .key(&home.agent, "owner-key", OWNER, &[&home.reviews], 3600)
        .await;
    let plain = home.agent_key().await;
    let peer = home.peer_key().await;
    let (stranger, _) = outsider(&home).await;
    let client = home.client(&owner).await;
    let peer_client = home.client(&peer).await;
    let cid = create(&client, "consume-auth-room", &[&home.reviews]).await;
    let task = tracked::create(&client, &cid, "consume-auth-task").await;
    let question = tracked::question(&client, &task, "consume-auth-question").await;
    let first = accepted_reply(
        mcp::call(
            &peer_client,
            "connect_reply",
            reply_input(&task, &question, 0),
        )
        .await,
    );
    let current = tracked::status(&client, &task).await;
    let input = json!({"request_id":"consume-auth-reply","task_id":task.id,
        "event_id":first.event_id,"expected_revision":current.revision});
    for (name, value) in [
        ("actor_id", json!(home.agent)),
        ("credential_id", json!(owner.id)),
    ] {
        let mut forged = input.clone();
        forged[name] = value;
        mcp::invalid(&client, tracked::CONSUME, forged).await;
    }
    for name in ["request_id", "task_id", "event_id", "expected_revision"] {
        let mut missing = input.clone();
        missing.as_object_mut().unwrap().remove(name);
        mcp::invalid(&client, tracked::CONSUME, missing).await;
    }
    let without = home.client(&plain).await;
    assert!(without
        .list_all_tools()
        .await
        .unwrap()
        .iter()
        .all(|tool| tool.name != tracked::CONSUME));
    mcp::invalid(&without, tracked::CONSUME, input.clone()).await;
    let other_task = tracked::create(&client, &cid, "other-consume-task").await;
    let mut wrong = input.clone();
    wrong["task_id"] = json!(other_task.id);
    assert_eq!(
        mcp::error(mcp::call(&client, tracked::CONSUME, wrong).await).code,
        "forbidden"
    );
    let stranger_owner = home
        .key(&stranger, "stranger-owner", OWNER, &[&stranger], 3600)
        .await;
    let foreign = home.client(&stranger_owner).await;
    assert!(foreign
        .list_all_tools()
        .await
        .unwrap()
        .iter()
        .any(|tool| tool.name == tracked::CONSUME));
    assert_eq!(
        mcp::error(mcp::call(&foreign, tracked::CONSUME, input.clone()).await).code,
        "forbidden"
    );
    assert_eq!(tracked::status(&client, &task).await, current);
    let accepted = mcp::outcome(mcp::call(&client, tracked::CONSUME, input.clone()).await);
    assert_eq!(tracked::record(accepted).revision, current.revision + 1);
    home.revoke(&owner).await;
    // A new key of the same owner reads the kept work and cannot repeat the
    // consumption that the revoked key made.
    let replacement = home
        .key(&home.agent, "owner-key-2", OWNER, &[&home.reviews], 3600)
        .await;
    let replacement_client = home.client(&replacement).await;
    assert!(!tracked::journal(&replacement_client, &task)
        .await
        .is_empty());
    assert_eq!(
        mcp::error(mcp::call(&replacement_client, tracked::CONSUME, input).await).code,
        "unauthorized"
    );
    replacement_client.cancel().await.unwrap();
    foreign.cancel().await.unwrap();
    without.cancel().await.unwrap();
    peer_client.cancel().await.unwrap();
    let _ = client.cancel().await;
}

async fn application(home: &Home, key: &Key) -> ApplicationClient {
    ApplicationClient::open(ApplicationClientConfig {
        endpoint: home.installed.http,
        credential: key.token.clone(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(30),
        timeout_ms: 10_000,
    })
    .await
    .unwrap()
}

fn application_file(home: &Home, key: &Key, name: &str) -> std::path::PathBuf {
    let path = home.installed.state.join(name);
    connect_server::cli::init::private_write(
        &path,
        toml::to_string_pretty(&ApplicationClientConfig {
            endpoint: home.installed.http,
            credential: key.token.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(30),
            timeout_ms: 10_000,
        })
        .unwrap()
        .as_bytes(),
    )
    .unwrap();
    path
}

/// "A separately authenticated operator revokes the agent key, then uses
/// existing protected issuance to obtain a current non-admin same-agent
/// identity key. It reads retained message/task/effect activity and cancels
/// work without borrowing the revoked key. A different operator identity
/// still cannot bypass conversation membership. The replacement key cannot
/// continue the original revoked task effect." With the documented command
/// `connect task-diagnostics` run on the new key (A4-13).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_the_agent_key_is_revoked_a_new_key_reads_the_kept_work_and_cannot_continue_it() {
    use connect_client::{task_diagnostics::*, tasks::*};
    let home = Home::start().await;
    let key = home
        .key(&home.agent, "owner-key", OWNER, &[&home.reviews], 3600)
        .await;
    let client = home.client(&key).await;
    let cid = create(&client, "operator-review-room", &[&home.reviews]).await;
    let record = tracked::create(&client, &cid, "operator-review-task").await;
    let effect_input = json!({"request_id":"inspectable-effect","task_id":record.id,
        "step_id":"inspectable-step","conversation_id":cid,
        "message":connect_protocol::messages::MessageDraft::text_all("Retain this agent activity after key revocation.")});
    assert!(matches!(
        tracked::task(mcp::outcome(
            mcp::call(&client, "connect_task_send", effect_input.clone()).await
        )),
        TaskOutcome::Tool(TaskToolResult::Completed { .. })
    ));
    home.revoke(&key).await;
    assert_eq!(
        home.bare(
            &key.token,
            None,
            &json!({"name":"connect_task_status","arguments":{"task_id":record.id}})
        )
        .await,
        [401, 401, 401]
    );
    // The operator is no member of the conversation and reads nothing of it.
    let mut operator = connect_client::canonical::CanonicalHttpClient::open(
        home.installed.application("operator"),
    )
    .await
    .unwrap();
    let refused = operator
        .history(&cid, serde_json::from_value(json!({"limit":100})).unwrap())
        .await;
    assert!(
        matches!(&refused, Err(connect_client::ClientError::Application(error)) if error.code == "forbidden"),
        "{:?}",
        refused.err()
    );
    let inspection = home
        .key(&home.agent, "inspection-key", OWNER, &[&home.reviews], 3600)
        .await;
    assert_ne!(inspection.token, key.token);
    let client = home.client(&inspection).await;
    let report = mcp::call(&client, "connect_inspect", json!({}))
        .await
        .structured_content
        .unwrap();
    assert!(report["data"]["operations"]
        .as_array()
        .unwrap()
        .iter()
        .all(|operation| !matches!(operation.as_str(), Some("*" | "admin"))));
    let kept = told(&client, &cid).await;
    assert_eq!(kept.len(), 1);
    assert_eq!(
        kept[0].1,
        "Retain this agent activity after key revocation."
    );
    assert_eq!(tracked::status(&client, &record).await.id, record.id);
    // The effect is found from the kept journal, not from an ID saved earlier.
    let effect_id = tracked::journal(&client, &record)
        .await
        .iter()
        .find_map(|event| match &event.data {
            TaskEventData::Effect(effect) => Some(effect.id.clone()),
            _ => None,
        })
        .unwrap();
    assert!(matches!(
        tracked::task(mcp::outcome(
            mcp::call(&client, "connect_effect_status", json!({"task_id":record.id,"effect_id":effect_id})).await
        )),
        TaskOutcome::Effect(effect) if effect.id == effect_id
            && effect.request_id == "inspectable-effect" && effect.outcome.is_some()
    ));
    let mut reader = application(&home, &inspection).await;
    reader.negotiate_task(&record.id).await.unwrap();
    let diagnostics = reader
        .task_diagnostics(&record.id, &Default::default(), 100)
        .await
        .unwrap();
    assert!(
        matches!(diagnostics.journal, DiagnosticSection::Available(ref page)
            if page.items.iter().any(|event| matches!(event.observation, DiagnosticObservation::Effect { .. })))
    );
    assert!(matches!(
        diagnostics.sources,
        DiagnosticSection::Available(_)
    ));
    let file = application_file(&home, &inspection, "retained-inspection.application.toml");
    let output = installed_program::connect(&[
        "task-diagnostics",
        "--config",
        file.to_str().unwrap(),
        "--task-id",
        &record.id,
    ])
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let printed: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(printed["journal"]["availability"], "available");
    assert_eq!(printed["sources"]["availability"], "available");
    // Reading does not bring back what the revoked key had started.
    let denied = mcp::call(&client, "connect_task_send", effect_input).await;
    assert_eq!(mcp::error(denied).code, "unauthorized");
    let denied = mcp::call(
        &client,
        "connect_task_send",
        json!({"request_id":"revoked-task-effect","task_id":record.id,
            "step_id":"revoked-task-effect","conversation_id":cid,
            "message":connect_protocol::messages::MessageDraft::text_all("Must remain denied.")}),
    )
    .await;
    assert_eq!(mcp::error(denied).code, "unauthorized");
    assert_eq!(
        tracked::record(mcp::outcome(
            mcp::call(
                &client,
                "connect_task_cancel",
                json!({"request_id":"operator-cancel","task_id":record.id,"reason":"Owner stopped the agent"}),
            )
            .await
        ))
        .state,
        TaskState::Cancelled
    );
    assert_eq!(told(&client, &cid).await.len(), 1);
    let diagnostics = reader
        .task_diagnostics(&record.id, &Default::default(), 100)
        .await
        .unwrap();
    assert_eq!(diagnostics.task.state, TaskState::Cancelled);
    // The reader's own key ends its reading.
    home.revoke(&inspection).await;
    let ended = reader
        .task_diagnostics(&record.id, &Default::default(), 100)
        .await;
    assert!(
        matches!(&ended, Err(connect_client::ClientError::Application(error)) if error.code == "unauthorized"),
        "{:?}",
        ended.err()
    );
    let output = installed_program::connect(&[
        "task-diagnostics",
        "--config",
        file.to_str().unwrap(),
        "--task-id",
        &record.id,
    ])
    .await;
    assert!(!output.status.success());
    let _ = client.cancel().await;
}

/// The same request through the tool and through the HTTP interface gives
/// the same answer; a repeated request is the first answer at either door.
async fn both_doors(
    tools: &mcp::Client,
    http: &mut ApplicationClient,
    operation: connect_protocol::Operation,
) -> Outcome {
    let seen = mcp::outcome(mcp::operation(tools, &operation).await);
    assert_eq!(
        http.execute(operation.try_into().unwrap()).await.unwrap(),
        seen
    );
    seen
}

/// "Successful resumable file begin/chunks/finalize/read/delete use native
/// receipt parity; received bytes and digest are verified, and
/// foreign/wrong-conversation/deleted reads deny bytes."
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_goes_up_in_pieces_and_only_its_conversation_reads_it() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use connect_protocol::Operation;
    use sha2::{Digest, Sha256};
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let (_, stranger_key) = outsider(&home).await;
    let client = home.client(&key).await;
    let mut http = application(&home, &key).await;
    let cid = create(&client, "file-room", &[&home.reviews]).await;
    let bytes = b"The project draft includes a verified file and voice conversation.";
    let Outcome::Artifact(upload) = both_doors(
        &client,
        &mut http,
        Operation::ArtifactBegin {
            to: connect_protocol::messages::MessageAudience::all(),
            request_id: "file-begin".into(),
            conversation_id: cid.clone(),
            name: "draft.txt".into(),
            media_type: "text/plain".into(),
            size: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            expires_at: None,
        },
    )
    .await
    else {
        panic!("file")
    };
    for (index, chunk) in bytes.chunks(19).enumerate() {
        both_doors(
            &client,
            &mut http,
            Operation::ArtifactAppend {
                request_id: format!("file-chunk-{index}"),
                conversation_id: cid.clone(),
                artifact_id: upload.id.clone(),
                offset: (index * 19) as u64,
                data: STANDARD.encode(chunk),
            },
        )
        .await;
    }
    let Outcome::Artifact(ready) = both_doors(
        &client,
        &mut http,
        Operation::ArtifactFinish {
            request_id: "file-finish".into(),
            conversation_id: cid.clone(),
            artifact_id: upload.id.clone(),
        },
    )
    .await
    else {
        panic!("file")
    };
    assert_eq!(ready.state, "ready");
    assert_eq!(ready.received, bytes.len() as u64);
    let get = Operation::ArtifactGet {
        conversation_id: cid.clone(),
        artifact_id: ready.id.clone(),
        offset: 0,
        limit: 1024,
    };
    let Outcome::ArtifactChunk(chunk) = both_doors(&client, &mut http, get.clone()).await else {
        panic!("bytes")
    };
    assert_eq!(STANDARD.decode(chunk.data).unwrap(), bytes);
    assert!(chunk.eof);
    let peer_client = home.client(&peer).await;
    let Outcome::ArtifactChunk(chunk) = mcp::outcome(mcp::operation(&peer_client, &get).await)
    else {
        panic!("bytes")
    };
    assert_eq!(STANDARD.decode(chunk.data).unwrap(), bytes);
    let foreign = home.client(&stranger_key).await;
    assert_eq!(
        mcp::error(mcp::operation(&foreign, &get).await).code,
        "forbidden"
    );
    let other = create(&client, "other-file-room", &[&home.reviews]).await;
    let mismatched = Operation::ArtifactGet {
        conversation_id: other,
        artifact_id: ready.id.clone(),
        offset: 0,
        limit: 1024,
    };
    assert_eq!(
        mcp::error(mcp::operation(&client, &mismatched).await).code,
        "forbidden"
    );
    let Outcome::Artifact(removed) = both_doors(
        &client,
        &mut http,
        Operation::ArtifactDelete {
            request_id: "file-delete".into(),
            conversation_id: cid.clone(),
            artifact_id: ready.id.clone(),
        },
    )
    .await
    else {
        panic!("file")
    };
    assert_eq!(removed.state, "deleted");
    assert_eq!(
        mcp::error(mcp::operation(&client, &get).await).code,
        "forbidden"
    );
    assert_eq!(
        mcp::error(mcp::operation(&peer_client, &get).await).code,
        "forbidden"
    );
    let view = context(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":100}),
        )
        .await,
    );
    assert!(view.items.iter().any(|item| item.source_id == ready.id));
    foreign.cancel().await.unwrap();
    peer_client.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

/// "All 23 existing communication tools match native regular-credential
/// outcomes". The old request dialect is retired (decision 014); the second
/// door today is the HTTP interface. Every case of the old list is either
/// answered alike at both doors, or its old tool is gone by name and refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_kept_tool_answers_like_the_http_interface_and_retired_ones_are_gone() {
    let home = Home::start().await;
    // The key holds every permission the old list's tools ask for, so a tool
    // that is not offered is one today's server does not offer.
    let mut operations = AGENT.to_vec();
    operations.extend([
        "call_start",
        "call_status",
        "call_end",
        "sip_dial",
        "sip_status",
        "sip_end",
    ]);
    let key = home
        .key(&home.agent, "wide-key", &operations, &[&home.reviews], 3600)
        .await;
    let client = home.client(&key).await;
    let mut http = application(&home, &key).await;
    let cid = create(&client, "ordinary-parity-room", &[&home.reviews]).await;
    let listed = client
        .list_all_tools()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| tool.name.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    let (mut alike, mut denied_alike, mut retired, mut reshaped) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for operation in operations::cases(&cid, &home.reviews) {
        let name = format!("connect_{}", operation.name());
        let Ok(request) =
            connect_client::application::ApplicationOperation::try_from(operation.clone())
        else {
            if listed.contains(&name) {
                reshaped.push(name);
                continue;
            }
            let mut input = serde_json::to_value(&operation).unwrap();
            input.as_object_mut().unwrap().remove("op");
            mcp::invalid(&client, &name, input).await;
            retired.push(name);
            continue;
        };
        if !listed.contains(&name) {
            // Kept at the HTTP interface, not offered to this key as a tool.
            let mut input = serde_json::to_value(&operation).unwrap();
            input.as_object_mut().unwrap().remove("op");
            mcp::invalid(&client, &name, input).await;
            retired.push(name);
            continue;
        }
        let seen = mcp::operation(&client, &operation).await;
        match http.execute(request).await {
            Ok(expected) => {
                assert_eq!(mcp::outcome(seen), expected, "{name}");
                alike.push(name);
            }
            Err(connect_client::ClientError::Application(expected)) => {
                assert_eq!(mcp::error(seen).code, expected.code, "{name}");
                denied_alike.push(format!("{name}={}", expected.code));
            }
            Err(error) => panic!("{name}: {error}"),
        }
    }
    assert_eq!(
        alike.len() + denied_alike.len() + retired.len() + reshaped.len(),
        29
    );
    assert_eq!(
        alike,
        [
            "connect_resolve",
            "connect_capabilities",
            "connect_context_view",
            "connect_context_deliveries",
            "connect_artifact_begin"
        ]
    );
    // Unknown files, messages and calls: the same refusal at both doors.
    assert_eq!(
        denied_alike,
        [
            "connect_message_receipts",
            "connect_artifact_append",
            "connect_artifact_finish",
            "connect_artifact_get",
            "connect_artifact_inspect",
            "connect_artifact_upload_link",
            "connect_artifact_download_link",
            "connect_artifact_link_get",
            "connect_artifact_link_append",
            "connect_artifact_delete",
            "connect_call_status",
            "connect_sip_status"
        ]
        .map(|name| format!("{name}=forbidden"))
    );
    assert_eq!(
        retired,
        [
            "connect_send",
            "connect_history",
            "connect_session_get",
            "connect_call_start",
            "connect_call_end",
            "connect_sip_dial",
            "connect_sip_end"
        ]
    );
    // Listed today with the current request form; the test of calls uses them.
    assert_eq!(
        reshaped,
        [
            "connect_session_invite",
            "connect_session_accept",
            "connect_session_reject",
            "connect_session_cancel",
            "connect_session_end"
        ]
    );
    assert!(
        told(&client, &cid).await.is_empty(),
        "no case wrote a message"
    );
    client.cancel().await.unwrap();
}

/// The third parity sentence of gate 4: availability, provider status,
/// health, browser binding and closing answer alike at both doors and show
/// no private configuration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn availability_delivery_health_and_closing_answer_alike_and_show_nothing_private() {
    use connect_protocol::{AvailabilityState, Operation};
    let home = Home::start().await;
    let key = home.agent_key().await;
    let client = home.client(&key).await;
    let mut http = application(&home, &key).await;
    let cid = create(&client, "ordinary-extra-room", &[&home.reviews]).await;
    for operation in [
        Operation::AvailabilitySet {
            request_id: "ordinary-available".into(),
            state: AvailabilityState::Available,
            preferred_route: None,
            expires_at: chrono::Utc::now().timestamp() + 300,
        },
        Operation::AvailabilityGet {
            identity_id: home.agent.clone(),
        },
        Operation::ProviderStatus {
            conversation_id: cid.clone(),
        },
    ] {
        both_doors(&client, &mut http, operation).await;
    }
    let seen = mcp::operation(&client, &Operation::Health {}).await;
    let text = serde_json::to_string(&seen).unwrap();
    assert!(!text.contains(home.installed.state.to_str().unwrap()));
    assert!(!text.contains(&key.token));
    let Outcome::Health {
        installation_id,
        profile,
        ..
    } = mcp::outcome(seen)
    else {
        panic!("health")
    };
    let Outcome::Health {
        installation_id: other,
        profile: other_profile,
        ..
    } = http.health().await.unwrap()
    else {
        panic!("health")
    };
    assert_eq!((installation_id, profile), (other, other_profile));
    let binding = Operation::BrowserBinding {
        conversation_id: None,
        session_id: None,
    };
    let seen = mcp::operation(&client, &binding).await;
    // No browser voice is configured on this installation: both doors refuse.
    assert_eq!(mcp::error(seen).code, "unsupported-operation");
    assert!(http.execute(binding.try_into().unwrap()).await.is_err());
    let close = json!({"conversation_id":cid,"operation_id":"ordinary-close","payload":{}});
    let closed = canonical(mcp::call(&client, "connect_conversation_close", close.clone()).await);
    assert_eq!(
        envelopes(&closed, "ack")[0]["payload"]["details"]["conversation"]["closed"],
        true
    );
    canonical(mcp::call(&client, "connect_conversation_close", close).await);
    let refused = mcp::call(
        &client,
        "connect_message_send",
        send_input(&cid, "closed-send", "Do not reopen a closed conversation."),
    )
    .await;
    assert!(refusal(refused) >= 400);
    assert!(home
        .http(&key)
        .await
        .send_message(
            "closed-send-http",
            &cid,
            "closed-send-http",
            connect_client::MessageDraft::text_all("Do not reopen a closed conversation."),
        )
        .await
        .is_err());
    client.cancel().await.unwrap();
}

fn call_input(
    cid: &str,
    operation: &str,
    session: &str,
    revision: Option<u64>,
    payload: Value,
) -> Value {
    let mut input = json!({"conversation_id":cid,"operation_id":operation,"session_id":session,"payload":payload});
    if let Some(revision) = revision {
        input["expected_revision"] = json!(revision);
    }
    input
}

/// The state the call has after an accepted call request, and the saved
/// record's ID.
fn call_state(answer: rmcp::model::CallToolResult) -> (String, String) {
    let answer = canonical(answer);
    let record = &envelopes(&answer, "operation.updated")[0]["payload"];
    assert_eq!(record["state"], "completed", "{record}");
    let data = &record["result"]["data"];
    let state = data["session"]["state"]
        .as_str()
        .or(data["state"].as_str())
        .unwrap();
    (
        state.to_owned(),
        record["record_id"].as_str().unwrap().to_owned(),
    )
}

/// "Invite/accept/status/end and cancel/reject have native result parity,
/// preserve prior message context, remain inbox-visible, and leave the
/// conversation usable." Today the call requests take the current form
/// (decision 014); the sound of an accepted call is proven by the native
/// media programs, not here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_are_invited_accepted_ended_cancelled_and_refused_and_the_conversation_goes_on() {
    let home = Home::start().await;
    let key = home.agent_key().await;
    let peer = home.peer_key().await;
    let (_, stranger_key) = outsider(&home).await;
    let client = home.client(&key).await;
    let peer_client = home.client(&peer).await;
    let cid = create(&client, "voice-room", &[&home.reviews]).await;
    say(
        &peer_client,
        &cid,
        "before-voice",
        "Keep the agreed delivery date: Friday.",
    )
    .await;
    let offer = json!({"to":[home.reviews],"medium":"voice","intent":"conference","capabilities_offer":{"audio":["g.711-mu"]}});
    let answer = json!({"capabilities_answer":{"audio":["g.711-mu"]}});
    let reason = |text: &str| json!({"reason_code":0,"reason":text});
    let invite = call_input(&cid, "voice-invite", "voice-1", None, offer.clone());
    let invited = call_state(mcp::call(&client, "connect_session_invite", invite.clone()).await);
    assert_eq!(invited.0, "invited");
    // The repeated request is the first one, not a second call.
    assert_eq!(
        call_state(mcp::call(&client, "connect_session_invite", invite).await),
        invited
    );
    // Neither a stranger nor the inviter accepts for the invited person.
    let foreign = home.client(&stranger_key).await;
    let accept = |operation: &str| call_input(&cid, operation, "voice-1", Some(0), answer.clone());
    assert_eq!(
        refusal(mcp::call(&foreign, "connect_session_accept", accept("foreign-accept")).await),
        403
    );
    assert_eq!(
        refusal(mcp::call(&client, "connect_session_accept", accept("self-accept")).await),
        403
    );
    let accepted = call_state(
        mcp::call(
            &peer_client,
            "connect_session_accept",
            accept("voice-accept"),
        )
        .await,
    );
    assert_eq!(accepted.0, "accepted");
    assert_eq!(
        call_state(
            mcp::call(
                &peer_client,
                "connect_session_accept",
                accept("voice-accept")
            )
            .await
        ),
        accepted
    );
    let status = canonical(
        mcp::call(
            &peer_client,
            "connect_operation_get",
            json!({"conversation_id":cid,"session_id":"voice-1","payload":{"operation_id":"voice-accept"}}),
        )
        .await,
    );
    assert_eq!(
        envelopes(&status, "operation.updated")[0]["payload"]["record_id"],
        accepted.1
    );
    let end = call_input(&cid, "voice-end", "voice-1", Some(1), reason("done"));
    let ended = call_state(mcp::call(&client, "connect_session_end", end.clone()).await);
    assert_eq!(ended.0, "ended");
    assert_eq!(
        call_state(mcp::call(&client, "connect_session_end", end).await),
        ended
    );
    // An ended call is not accepted again.
    assert!(
        refusal(
            mcp::call(
                &peer_client,
                "connect_session_accept",
                call_input(&cid, "late-accept", "voice-1", Some(2), answer.clone())
            )
            .await
        ) >= 400
    );

    let second = call_input(&cid, "voice-invite-2", "voice-2", None, offer.clone());
    assert_eq!(
        call_state(mcp::call(&client, "connect_session_invite", second).await).0,
        "invited"
    );
    let cancel = call_input(
        &cid,
        "voice-cancel",
        "voice-2",
        Some(0),
        reason("changed plans"),
    );
    assert_eq!(
        call_state(mcp::call(&client, "connect_session_cancel", cancel).await).0,
        "cancelled"
    );
    let third = call_input(&cid, "voice-invite-3", "voice-3", None, offer);
    assert_eq!(
        call_state(mcp::call(&client, "connect_session_invite", third).await).0,
        "invited"
    );
    let reject = call_input(&cid, "voice-reject", "voice-3", Some(0), reason("busy"));
    assert_eq!(
        call_state(mcp::call(&peer_client, "connect_session_reject", reject).await).0,
        "rejected"
    );

    // The message from before the calls and the calls are in the context,
    // the other person's inbox shows the conversation, and it is still usable.
    let view = context(
        mcp::call(
            &client,
            "connect_context_view",
            json!({"conversation_id":cid,"limit":100}),
        )
        .await,
    );
    assert!(view.items.iter().any(|item| item.body.contains("Friday")));
    for call in ["voice-1", "voice-2", "voice-3"] {
        assert!(
            view.items.iter().any(|item| item.source_id == call),
            "{call}"
        );
    }
    let inbox = mcp::call(
        &peer_client,
        "connect_inbox",
        json!({"limit":100,"wait_ms":0}),
    )
    .await
    .structured_content
    .unwrap();
    assert!(inbox.to_string().contains(&cid), "{inbox}");
    say(
        &client,
        &cid,
        "after-voice",
        "Voice legs ended; the same conversation remains open.",
    )
    .await;
    assert_eq!(told(&peer_client, &cid).await.len(), 2);
    foreign.cancel().await.unwrap();
    peer_client.cancel().await.unwrap();
    client.cancel().await.unwrap();
}

async fn export(home: &Home, source: &str, output: &std::path::Path) -> std::process::Output {
    let state = &home.installed.state;
    installed_program::connect(&[
        "agent-access",
        "export-codex",
        "--config",
        state.join(source).to_str().unwrap(),
        "--server-config",
        state.join("server.toml").to_str().unwrap(),
        "--mcp-address",
        &home.tools.to_string(),
        "--output",
        output.to_str().unwrap(),
    ])
    .await
}

fn files_below(directory: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files_below(&path, found);
        } else {
            found.push(path);
        }
    }
}

/// "Export contains only the selected non-admin identity key; skill/manifest
/// contain no credential or operator/provider secret. A second export
/// refuses and leaves the first unchanged; operator and revoked sources are
/// refused." Run as the documented command on the installation, and the
/// exported key is then used on the tool listener.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_export_command_hands_out_only_the_chosen_agent_key() {
    let home = Home::start().await;
    let state = home.installed.state.clone();
    let output = home.installed.temp.path().join("ordinary-host");
    let done = export(&home, "agent.toml", &output).await;
    assert!(
        done.status.success(),
        "{}",
        String::from_utf8_lossy(&done.stderr)
    );
    let told: Value = serde_json::from_slice(&done.stdout).unwrap();
    assert_eq!(told["status"], "agent-exported");
    assert_eq!(told["identity_id"], home.agent.as_str());
    assert_eq!(told["mcp_uri"], format!("http://{}/mcp", home.tools));
    let exported: toml::Value =
        toml::from_str(&std::fs::read_to_string(output.join("agent.toml")).unwrap()).unwrap();
    assert_eq!(exported["identity_id"].as_str(), Some(home.agent.as_str()));
    let token = exported["credential"].as_str().unwrap().to_owned();
    // Every secret of the installation, and the key itself outside agent.toml.
    let mut secrets = vec![token.clone().into_bytes()];
    for name in [
        "operator-signing.der",
        "agent-signing.der",
        "reviews-signing.der",
        "server-signing.der",
        "private-key.der",
    ] {
        secrets.push(std::fs::read(state.join(name)).unwrap());
    }
    for name in ["operator.application.toml", "reviews.application.toml"] {
        let file: toml::Value =
            toml::from_str(&std::fs::read_to_string(state.join(name)).unwrap()).unwrap();
        secrets.push(file["credential"].as_str().unwrap().as_bytes().to_vec());
    }
    let mut files = Vec::new();
    files_below(&output, &mut files);
    assert!(files.len() >= 4, "{files:?}");
    for file in &files {
        let name = file.file_name().unwrap().to_str().unwrap();
        assert!(
            !["operator.toml", "task-grant.json", "grant-renewal.json"].contains(&name)
                && !name.ends_with(".der")
                && !name.ends_with(".env"),
            "{name}"
        );
        let bytes = std::fs::read(file).unwrap();
        for (index, secret) in secrets.iter().enumerate() {
            if index == 0 && name == "agent.toml" {
                continue;
            }
            assert!(
                !bytes.windows(secret.len()).any(|part| part == secret),
                "{name} holds secret {index}"
            );
        }
    }
    // The exported key works on the listener as the agent and is no administrator.
    let key = Key {
        id: exported["credential_id"].as_str().unwrap().to_owned(),
        token,
    };
    let client = home.client(&key).await;
    let report = mcp::call(&client, "connect_inspect", json!({}))
        .await
        .structured_content
        .unwrap();
    assert_eq!(report["data"]["identity_id"], home.agent.as_str());
    assert_eq!(report["data"]["credential_id"], key.id.as_str());
    assert!(report["data"]["operations"]
        .as_array()
        .unwrap()
        .iter()
        .all(|operation| !matches!(operation.as_str(), Some("*" | "admin"))));
    let named = client
        .list_all_tools()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| tool.name.to_string())
        .collect::<Vec<_>>();
    for tool in ["connect_issue", "connect_create_identity", "connect_revoke"] {
        assert!(!named.iter().any(|name| name == tool), "{tool}");
    }
    let cid = create(&client, "exported-key-room", &[&home.reviews]).await;
    say(&client, &cid, "exported-hello", "The exported key talks.").await;
    // A second export refuses and leaves the first as it was.
    let first = std::fs::read(output.join("agent.toml")).unwrap();
    assert!(!export(&home, "agent.toml", &output).await.status.success());
    assert_eq!(std::fs::read(output.join("agent.toml")).unwrap(), first);
    // The operator's file is refused.
    let forbidden = home.installed.temp.path().join("operator-host");
    assert!(!export(&home, "operator.toml", &forbidden)
        .await
        .status
        .success());
    assert!(!forbidden.exists());
    // A revoked source is refused, and its exported copy stops working.
    home.revoke(&key).await;
    let denied = home.installed.temp.path().join("revoked-host");
    assert!(!export(&home, "agent.toml", &denied).await.status.success());
    assert!(!denied.exists());
    assert_eq!(
        home.bare(
            &key.token,
            None,
            &json!({"name":"connect_inspect","arguments":{}})
        )
        .await,
        [401, 401, 401]
    );
    let _ = client.cancel().await;
}

/// "Export contains only the selected non-admin identity key; skill/manifest
/// contain no credential or operator/provider secret." Here with everything
/// secret that the installation and the exporting process hold: every key in
/// every file of the installation, keys issued later to other identities, and
/// provider secrets in the command's environment and beside the installation.
/// Every file of the export, its file names and what the command prints are
/// searched for each of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_export_holds_no_secret_of_the_operator_a_provider_or_another_identity() {
    let home = Home::start().await;
    let state = home.installed.state.clone();
    let provider = [
        ("VAPI_API_KEY", "provider-vapi-secret-7f3a91c2d4e5b6a7"),
        ("TELNYX_API_KEY", "provider-telnyx-secret-0b1c2d3e4f5a6978"),
        (
            "CONNECT_SIP_PASSWORD",
            "provider-sip-secret-91a2b3c4d5e6f708",
        ),
    ];
    let beside = "provider-file-secret-5d6e7f8091a2b3c4";
    std::fs::write(state.join("private-provider.env"), beside).unwrap();
    let later = [
        home.peer_key().await.token,
        home.key(&home.reviews, "second-peer-key", AGENT, &[&home.agent], 600)
            .await
            .token,
    ];
    let output = home.installed.temp.path().join("ordinary-host");
    let done = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args([
            "agent-access",
            "export-codex",
            "--config",
            state.join("agent.toml").to_str().unwrap(),
            "--server-config",
            state.join("server.toml").to_str().unwrap(),
            "--mcp-address",
            &home.tools.to_string(),
            "--output",
            output.to_str().unwrap(),
        ])
        .envs(provider)
        .output()
        .await
        .unwrap();
    assert!(
        done.status.success(),
        "{}",
        String::from_utf8_lossy(&done.stderr)
    );
    let exported: toml::Value =
        toml::from_str(&std::fs::read_to_string(output.join("agent.toml")).unwrap()).unwrap();
    assert_eq!(exported["identity_id"].as_str(), Some(home.agent.as_str()));
    let own = exported["credential"].as_str().unwrap().as_bytes().to_vec();

    // Each secret with a name for the failure message.
    let mut secrets: Vec<(String, Vec<u8>)> = Vec::new();
    for (name, value) in provider {
        secrets.push((format!("environment {name}"), value.as_bytes().to_vec()));
    }
    secrets.push(("private-provider.env".into(), beside.as_bytes().to_vec()));
    for (index, token) in later.iter().enumerate() {
        secrets.push((format!("later key {index}"), token.as_bytes().to_vec()));
    }
    let mut installation = Vec::new();
    files_below(&state, &mut installation);
    let mut keys_read = 0;
    for file in &installation {
        let name = file.file_name().unwrap().to_str().unwrap().to_owned();
        if name.ends_with(".der") && name != "certificate.der" {
            secrets.push((name, std::fs::read(file).unwrap()));
            keys_read += 1;
        } else if name.ends_with(".toml") {
            let Ok(text) = std::fs::read_to_string(file) else {
                continue;
            };
            let Ok(value) = toml::from_str::<toml::Value>(&text) else {
                continue;
            };
            if let Some(key) = value.get("credential").and_then(|v| v.as_str()) {
                if key.as_bytes() != own {
                    secrets.push((format!("credential of {name}"), key.as_bytes().to_vec()));
                    keys_read += 1;
                }
            }
        }
    }
    // The operator's key, another identity's key and the private keys were found.
    assert!(
        keys_read >= 6,
        "{keys_read} keys read from the installation"
    );
    for needed in ["credential of operator.toml", "credential of reviews.toml"] {
        assert!(secrets.iter().any(|(name, _)| name == needed), "{needed}");
    }
    let holds =
        |bytes: &[u8], secret: &[u8]| bytes.windows(secret.len()).any(|part| part == secret);

    let mut files = Vec::new();
    files_below(&output, &mut files);
    assert!(files.len() >= 4, "{files:?}");
    let mut own_seen = Vec::new();
    for file in &files {
        let name = file.file_name().unwrap().to_str().unwrap();
        let bytes = std::fs::read(file).unwrap();
        for (secret_name, secret) in &secrets {
            assert!(!holds(&bytes, secret), "{name} holds {secret_name}");
            assert!(
                !holds(file.to_str().unwrap().as_bytes(), secret),
                "a file name holds {secret_name}"
            );
        }
        if holds(&bytes, &own) {
            own_seen.push(name.to_owned());
        }
    }
    // The chosen agent's own key is in its one file and nowhere else.
    assert_eq!(own_seen, ["agent.toml"]);
    for (stream, bytes) in [("output", &done.stdout), ("error output", &done.stderr)] {
        assert!(!holds(bytes, &own), "the command's {stream} holds the key");
        for (secret_name, secret) in &secrets {
            assert!(
                !holds(bytes, secret),
                "the command's {stream} holds {secret_name}"
            );
        }
    }
}

/// "Protected identity setup rechecks current admin, creates the first
/// identity once and denies changed intent." Through the administration
/// interface of the installed server: the old test called the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_is_made_once_by_the_current_operator_only() {
    let home = Home::start().await;
    let command = |alias: &str| ProvisioningCommand::Identity {
        operation_id: "first-agent".into(),
        alias: alias.into(),
        kind: IdentityKind::Ai,
        display_name: None,
    };
    let mut operator = home.operator().await;
    let ProvisioningOutcome::Identity { identity_id, .. } =
        operator.provision(command("first-agent")).await.unwrap()
    else {
        panic!("identity")
    };
    let ProvisioningOutcome::Identity {
        identity_id: again, ..
    } = operator.provision(command("first-agent")).await.unwrap()
    else {
        panic!("identity")
    };
    assert_eq!(again, identity_id, "a repeat is the first creation");
    let changed = operator.provision(command("another-agent")).await;
    assert!(
        matches!(&changed, Err(connect_client::ClientError::Application(error)) if error.code.contains("conflict")),
        "{:?}",
        changed.err()
    );
    // An ordinary key makes no identity, also not by repeating the operator's request.
    let key = home.agent_key().await;
    let mut ordinary = application(&home, &key).await;
    for alias in ["first-agent", "by-an-agent"] {
        let refused = ordinary.provision(command(alias)).await;
        assert!(
            matches!(&refused, Err(connect_client::ClientError::Application(error)) if error.code == "forbidden"),
            "{:?}",
            refused.err()
        );
    }
    // The operator's key is revoked: the repeat that was answered before is refused now.
    let token = home.installed.application("operator").credential;
    let client = home
        .client(&Key {
            id: String::new(),
            token,
        })
        .await;
    let report = mcp::call(&client, "connect_inspect", json!({}))
        .await
        .structured_content
        .unwrap();
    let own = report["data"]["credential_id"].as_str().unwrap().to_owned();
    operator
        .provision(ProvisioningCommand::RevokeCredential {
            operation_id: "operator-ends-own-key".into(),
            credential_id: own,
        })
        .await
        .unwrap();
    let refused = operator.provision(command("first-agent")).await;
    assert!(
        matches!(&refused, Err(connect_client::ClientError::Application(error)) if error.code == "unauthorized"),
        "{:?}",
        refused.err()
    );
    let _ = client.cancel().await;
}
