//! The same command through every way into the server: the signed protocol,
//! HTTP, the agent tools, the command line, and the TypeScript and Python
//! packages. One command is one operation, whichever way it came first and
//! whichever way it is asked again.
use super::*;
use connect_client::canonical::CanonicalHttpClient;
use sdk_handles::journal;
use std::path::PathBuf;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout},
};

const ENTRIES: [&str; 6] = [
    "signed",
    "http",
    "tools",
    "command line",
    "typescript",
    "python",
];

/// One canonical command as a caller means it.
#[derive(Clone)]
struct Ask {
    kind: &'static str,
    payload: Value,
    cid: String,
    operation: Option<String>,
    revision: Option<u64>,
}
impl Ask {
    fn read(kind: &'static str, cid: &str, payload: Value) -> Self {
        Self {
            kind,
            payload,
            cid: cid.into(),
            operation: None,
            revision: None,
        }
    }
    fn change(kind: &'static str, cid: &str, operation: &str, payload: Value) -> Self {
        Self {
            operation: Some(operation.into()),
            ..Self::read(kind, cid, payload)
        }
    }
    fn operation_get(cid: &str, operation: &str) -> Self {
        Self::read("operation.get", cid, json!({"operation_id":operation}))
    }
}

/// The frames of an answer, or what the refusal said.
type Answer = Result<Vec<Value>, String>;

fn payload_of(frames: &[Value], kind: &str) -> Value {
    frames
        .iter()
        .find(|frame| frame["type"] == kind)
        .unwrap_or_else(|| panic!("no {kind} in {frames:?}"))["payload"]
        .clone()
}
fn answer(frames: Vec<Value>) -> Answer {
    match frames.iter().find(|frame| frame["type"] == "error") {
        Some(error) => Err(error["payload"].to_string()),
        None => Ok(frames),
    }
}

/// One SDK process that takes a command per line.
struct Probe {
    child: Child,
    input: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
}
impl Probe {
    fn start(mut command: tokio::process::Command, spec: &Path) -> Self {
        let mut child = command
            .arg(spec)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Self {
            child,
            input,
            lines,
        }
    }
    async fn ask(&mut self, ask: &Ask) -> Answer {
        let mut scope = json!({"cid":ask.cid});
        if let Some(operation) = &ask.operation {
            scope["operation_id"] = json!(operation);
        }
        if let Some(revision) = ask.revision {
            scope["expected_revision"] = json!(revision);
        }
        let line = json!({"type":ask.kind,"payload":ask.payload,"scope":scope}).to_string();
        self.input.write_all(line.as_bytes()).await.unwrap();
        self.input.write_all(b"\n").await.unwrap();
        self.input.flush().await.unwrap();
        let line = tokio::time::timeout(Duration::from_secs(20), self.lines.next_line())
            .await
            .expect("the SDK process answers")
            .unwrap()
            .expect("the SDK process goes on");
        let mut value: Value = serde_json::from_str(&line).unwrap();
        if !value["refused"].is_null() {
            return Err(value["refused"].to_string());
        }
        answer(serde_json::from_value(value["frames"].take()).unwrap())
    }
    async fn finish(mut self) {
        drop(self.input);
        let status = tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .expect("the SDK process ends with its input")
            .unwrap();
        assert!(status.success());
    }
}

/// Every way in, all under one person's one credential.
struct Entries {
    signed: CanonicalClient,
    http: CanonicalHttpClient,
    tools: canonical_mcp::McpClient,
    config: PathBuf,
    typescript: Probe,
    python: Probe,
}
impl Entries {
    async fn open(f: &Fixture, client: &CanonicalClientConfig, name: &str) -> Self {
        let private = |file: String, text: String| {
            let path = f.temp.path().join(file);
            init::private_write(&path, text.as_bytes()).unwrap();
            path
        };
        let mut http = canonical_http_config(f);
        http.credential = client.credential.clone();
        let spec = private(
            format!("entries-{name}.json"),
            json!({"endpoint":format!("http://{}",http.endpoint),"credential":client.credential})
                .to_string(),
        );
        let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdk/tests");
        Self {
            signed: CanonicalClient::open(client.clone()).await.unwrap(),
            http: CanonicalHttpClient::open(http).await.unwrap(),
            tools: canonical_mcp::client(f.server.mcp_address.unwrap(), &client.credential).await,
            config: private(
                format!("entries-{name}.toml"),
                toml::to_string(client).unwrap(),
            ),
            typescript: Probe::start(
                installed_sdks::node(&tests.join("canonical_command_probe.mjs")),
                &spec,
            ),
            python: Probe::start(
                installed_sdks::python(&tests.join("canonical_command_probe.py")),
                &spec,
            ),
        }
    }
    async fn ask(&mut self, entry: &str, ask: &Ask) -> Answer {
        let scope = CommandScope {
            conversation_id: Some(ask.cid.clone()),
            operation_id: ask.operation.clone(),
            expected_revision: ask.revision,
            ..Default::default()
        };
        let batch = match entry {
            "signed" => {
                self.signed
                    .request_value(ask.kind, ask.payload.clone(), scope)
                    .await
            }
            "http" => {
                self.http
                    .request_value(ask.kind, ask.payload.clone(), scope)
                    .await
            }
            "tools" => return self.tool(ask).await,
            "command line" => return self.command_line(ask).await,
            "typescript" => return self.typescript.ask(ask).await,
            "python" => return self.python.ask(ask).await,
            other => panic!("{other} is no way in"),
        };
        let frames = batch.unwrap().frames;
        answer(frames.iter().map(|f| f.original().clone()).collect())
    }
    fn arguments(ask: &Ask) -> (&'static str, Value) {
        let tool = match ask.kind {
            "message.send" => "connect_message_send",
            "message.history" => "connect_message_history",
            "operation.get" => "connect_operation_get",
            "conversation.participant.add" => "connect_conversation_participant_add",
            "conversation.participant.update" => "connect_conversation_participant_update",
            "conversation.participant.remove" => "connect_conversation_participant_remove",
            other => panic!("no tool for {other}"),
        };
        let mut arguments = json!({"conversation_id":ask.cid,"payload":ask.payload});
        if let Some(operation) = &ask.operation {
            arguments["operation_id"] = json!(operation);
        }
        if let Some(revision) = ask.revision {
            arguments["expected_revision"] = json!(revision);
        }
        (tool, arguments)
    }
    async fn tool(&self, ask: &Ask) -> Answer {
        let (tool, arguments) = Self::arguments(ask);
        self.call(tool, arguments).await
    }
    async fn call(&self, tool: &str, arguments: Value) -> Answer {
        let request = rmcp::model::CallToolRequestParams::new(tool.to_owned())
            .with_arguments(arguments.as_object().unwrap().clone());
        let result = match self.tools.call_tool(request).await {
            Ok(result) => result,
            Err(refused) => return Err(refused.to_string()),
        };
        let mut value = result.structured_content.unwrap_or_default();
        if result.is_error == Some(true) {
            return Err(value.to_string());
        }
        answer(serde_json::from_value(value["data"]["envelopes"].take()).unwrap())
    }
    async fn command_line(&self, ask: &Ask) -> Answer {
        let (_, value) = canonical_stdio::one_shot(
            &self.config,
            json!({"command":{"type":ask.kind,"payload":ask.payload},
                "scope":{"conversation_id":ask.cid,"operation_id":ask.operation,
                    "expected_revision":ask.revision}}),
        )
        .await;
        if let Some(refused) = value.get("Err") {
            return Err(refused.to_string());
        }
        answer(serde_json::from_value(value["Ok"]["data"]["frames"].clone()).unwrap())
    }
    async fn close(self) {
        self.typescript.finish().await;
        self.python.finish().await;
        self.tools.cancel().await.unwrap();
        self.signed.shutdown().await.unwrap();
    }
}

/// One conversation of the caller, the person written to and one more member,
/// and the participant IDs of the last two.
struct Room {
    f: Fixture,
    cid: String,
    addressed: String,
    bystander: ClientConfig,
}
impl Room {
    async fn new(algorithm: &str) -> Self {
        warm_connect_helper().await;
        let f = Fixture::with_configured_mcp(algorithm, &[]).await;
        let person = f.server.durable_identity("bystander").await.id;
        let key = f
            .server
            .store
            .issue(
                &person,
                Scope::collaboration(vec!["*".into()]),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let bystander = ClientConfig {
            credential: key.token,
            identity_id: person.clone(),
            credential_id: key.id,
            ..f.peer.clone()
        };
        let mut owner = CanonicalClient::open(f.client.clone()).await.unwrap();
        let mut input = connect_client::conversations::CreateRequest::persistent(vec![
            f.peer.identity_id.clone(),
            person,
        ]);
        input.tenant_id = Some("tnt_default".into());
        let cid = owner
            .create_conversation("entries-room", input)
            .await
            .unwrap()
            .id;
        owner.shutdown().await.unwrap();
        let mut room = Self {
            f,
            cid,
            addressed: String::new(),
            bystander,
        };
        room.addressed = room.members().1[&room.f.peer.identity_id].0.clone();
        room
    }
    /// The revision, and each present person's participant ID and role.
    fn members(&self) -> (u64, std::collections::BTreeMap<String, (String, String)>) {
        // A reader who may see every member, on a credential of its own.
        let store = &self.f.server.store;
        let reader = store
            .issue(
                &self.f.client.identity_id,
                Scope::collaboration(vec!["*".into()]),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let state = store.membership_snapshot(&reader.id, &self.cid).unwrap();
        let members = state.participants.into_iter().map(|p| {
            let shown = serde_json::to_value(&p).unwrap();
            (
                p.identity_id,
                (p.participant_id, shown["role"].as_str().unwrap().into()),
            )
        });
        (state.revision, members.collect())
    }
    /// A message that only the addressed person may read.
    fn message(&self, id: &str, body: &str) -> Ask {
        Ask::change(
            "message.send",
            &self.cid,
            &format!("send-{id}"),
            json!({"msg_id":id,"to":[self.addressed],"content_type":"text/plain","body":body,
                "body_encoding":"utf8","label":"connect-messages","attachments":[],
                "in_reply_to_msg":null}),
        )
    }
    async fn reader(&self, who: &ClientConfig) -> CanonicalHttpClient {
        let mut config = canonical_http_config(&self.f);
        config.credential = who.credential.clone();
        CanonicalHttpClient::open(config).await.unwrap()
    }
    /// The bodies of the messages that a person reads here, by message ID.
    async fn read_by(&self, who: &ClientConfig) -> std::collections::BTreeMap<String, String> {
        let history = self
            .reader(who)
            .await
            .history(
                &self.cid,
                serde_json::from_value(json!({"limit":100})).unwrap(),
            )
            .await
            .unwrap();
        let read = history.messages.len();
        let messages = history
            .messages
            .into_iter()
            .map(|m| (m.msg_id.as_str().to_owned(), m.body))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(messages.len(), read, "a message was read twice");
        messages
    }
}

/// The messages of a history answer: ID and whole payload.
fn history(frames: &[Value]) -> Vec<Value> {
    frames
        .iter()
        .filter(|frame| frame["type"] == "message.send")
        .map(|frame| frame["payload"].clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_message_through_every_way_in_is_saved_once_and_read_only_by_the_people_addressed() {
    let room = Room::new("EdDSA").await;
    let f = &room.f;
    let mut ways = Entries::open(f, &f.client, "owner").await;
    for (n, first) in ENTRIES.into_iter().enumerate() {
        // Each way in is once the one that saves the message.
        let id = format!("message-{n}");
        let ask = room.message(&id, &format!("only for one person, by {first}"));
        let operation = ask.operation.clone().unwrap();
        let receipt = payload_of(&ways.ask(first, &ask).await.unwrap(), "ack");
        assert_eq!(
            receipt["details"]["data"]["receipt"]["operation_id"], operation,
            "{first}: {receipt}"
        );
        let status = Ask::operation_get(&room.cid, &operation);
        let saved = payload_of(
            &ways.ask(first, &status).await.unwrap(),
            "operation.updated",
        );
        assert_eq!(saved["state"], "completed", "{first}");
        let mut other = ask.clone();
        other.payload["body"] = json!("another text under the same name");
        for way in ENTRIES {
            let again = ways.ask(way, &ask).await.unwrap();
            assert_eq!(payload_of(&again, "ack"), receipt, "{way} after {first}");
            let read = ways.ask(way, &status).await.unwrap();
            assert_eq!(
                payload_of(&read, "operation.updated"),
                saved,
                "{way} after {first}"
            );
            let refused = ways.ask(way, &other).await.unwrap_err();
            assert!(
                refused.contains("409") || refused.contains("conflict"),
                "{way} after {first}: {refused}"
            );
        }
        assert_eq!(journal::mutations(f, &operation), 1, "{first}");
    }
    // Every way in reads the same private history, each message once.
    let query = Ask::read("message.history", &room.cid, json!({"limit":100}));
    let expected = history(&ways.ask("signed", &query).await.unwrap());
    assert_eq!(expected.len(), ENTRIES.len());
    for way in ENTRIES {
        assert_eq!(
            history(&ways.ask(way, &query).await.unwrap()),
            expected,
            "{way}"
        );
    }
    let written = expected
        .iter()
        .map(|m| (m["msg_id"].clone(), m["body"].clone()))
        .map(|(id, body)| (id.as_str().unwrap().into(), body.as_str().unwrap().into()))
        .collect::<std::collections::BTreeMap<String, String>>();
    assert_eq!(room.read_by(&f.peer).await, written);
    // A member who was not addressed reads none of them and is told nothing.
    assert!(room.read_by(&room.bystander).await.is_empty());
    let mut bystander = room.reader(&room.bystander).await;
    for n in 0..ENTRIES.len() {
        let asked = bystander
            .operation_get(
                &format!("send-message-{n}"),
                CommandScope {
                    conversation_id: Some(room.cid.clone()),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(&asked, Err(ClientError::Application(e)) if e.code == "forbidden"),
            "{asked:?}"
        );
    }
    ways.close().await;
    room.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn membership_changes_through_every_way_in_need_the_named_right_and_share_one_receipt() {
    let room = Room::new("EdDSA").await;
    let f = &room.f;
    let mut ways = Entries::open(f, &f.client, "owner").await;
    // The same person under a credential that may write and not manage.
    let writer = canonical_native_connections::party_with_scope(
        f,
        &f.client.identity_id,
        501,
        vec!["data".into()],
        Scope::communications(vec!["*".into()]),
    );
    let mut narrow = Entries::open(f, &writer, "writer").await;
    for (n, first) in ENTRIES.into_iter().enumerate() {
        let person = f.server.durable_identity(&format!("guest-{n}")).await.id;
        for step in ["add", "update", "remove"] {
            let (revision, before) = room.members();
            let participant = before.get(&person).map(|(id, _)| id.clone());
            let (kind, payload) = match step {
                "add" => (
                    "conversation.participant.add",
                    json!({"identity_id":person,"kind":"human","role":"participant"}),
                ),
                "update" => (
                    "conversation.participant.update",
                    json!({"participant_id":participant.clone().unwrap(),"role":"reviewer"}),
                ),
                _ => (
                    "conversation.participant.remove",
                    json!({"participant_id":participant.clone().unwrap()}),
                ),
            };
            let mut ask = Ask::change(kind, &room.cid, &format!("{step}-{n}"), payload);
            ask.revision = Some(revision);
            let operation = ask.operation.clone().unwrap();
            // Without the named right nothing changes, whichever way it comes.
            let refused = narrow.ask(first, &ask).await.unwrap_err();
            assert!(!refused.contains(&person), "{first} {step}: {refused}");
            assert_eq!(journal::mutations(f, &operation), 0, "{first} {step}");
            assert_eq!(room.members(), (revision, before.clone()), "{first} {step}");
            // A tool takes no caller-made authority beside the command.
            let (tool, arguments) = Entries::arguments(&ask);
            for field in ["actor", "credential_id", "action"] {
                let mut forged = arguments.clone();
                forged[field] = json!("caller-injected");
                ways.call(tool, forged).await.unwrap_err();
            }
            assert_eq!(room.members(), (revision, before), "{first} {step}");

            let receipt = payload_of(&ways.ask(first, &ask).await.unwrap(), "ack");
            let (changed, after) = room.members();
            assert!(changed > revision, "{first} {step}");
            match step {
                "add" => assert_eq!(after[&person].1, "participant", "{first}"),
                "update" => assert_eq!(after[&person].1, "reviewer", "{first}"),
                _ => assert!(!after.contains_key(&person), "{first}"),
            }
            for way in ENTRIES {
                let again = ways.ask(way, &ask).await.unwrap();
                assert_eq!(
                    payload_of(&again, "ack"),
                    receipt,
                    "{step}: {way} after {first}"
                );
            }
            assert_eq!(room.members(), (changed, after), "{first} {step}");
            assert_eq!(journal::mutations(f, &operation), 1, "{first} {step}");
        }
    }
    // Nor can the writer's credential read a manager's receipt out of a repeat.
    let (revision, before) = room.members();
    for way in ENTRIES {
        let mut ask = Ask::change(
            "conversation.participant.remove",
            &room.cid,
            &format!("unnamed-{}", way.replace(' ', "-")),
            json!({"participant_id":room.addressed}),
        );
        ask.revision = Some(revision);
        narrow.ask(way, &ask).await.unwrap_err();
    }
    assert_eq!(room.members(), (revision, before));
    narrow.close().await;
    ways.close().await;
    room.f.server.shutdown().await.unwrap();
}

/// The answers to a message and to a new member are lost with the connection,
/// and the login is changed before anybody asks again. Both are still the ones
/// saved, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_with_a_lost_answer_keep_their_one_receipt_after_the_credential_changed() {
    for algorithm in ["EdDSA", "ES256"] {
        let mut room = Room::new(algorithm).await;
        let guest = room.f.server.durable_identity("late-guest").await.id;
        let message = room.message("unread-answer", "the answer to this one is never read");
        let mut other_message = message.clone();
        other_message.payload["body"] = json!("another text under the same name");
        let mut member = Ask::change(
            "conversation.participant.add",
            &room.cid,
            "unread-member",
            json!({"identity_id":guest,"kind":"human","role":"participant"}),
        );
        member.revision = Some(room.members().0);
        let mut other_member = member.clone();
        other_member.payload["role"] = json!("reviewer");
        for ask in [&message, &member] {
            let operation = ask.operation.clone().unwrap();
            let mut leaving = CanonicalClient::open(room.f.client.clone()).await.unwrap();
            leaving
                .send_value(
                    ask.kind,
                    ask.payload.clone(),
                    CommandScope {
                        conversation_id: Some(room.cid.clone()),
                        operation_id: Some(operation.clone()),
                        expected_revision: ask.revision,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while journal::mutations(&room.f, &operation) == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the command is saved");
            leaving.close();
        }
        let members = room.members();
        assert!(members.1.contains_key(&guest));

        let store = room.f.server.store.clone();
        let old = store.authenticate(&room.f.client.credential).unwrap();
        let next = store
            .issue(
                &room.f.client.identity_id,
                Scope::collaboration(vec!["*".into()]),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        room.f.key_revision = bind(
            &room.f,
            &next.id,
            room.f.key_revision,
            "lost-answer-binding",
        );
        let admin = store.authenticate(&room.f.admin).unwrap();
        tokio::task::spawn_blocking(move || store.revoke(&admin, &old.credential_id))
            .await
            .unwrap()
            .unwrap();
        assert!(CanonicalClient::open(room.f.client.clone()).await.is_err());
        room.f.client.credential = next.token;

        let mut ways = Entries::open(&room.f, &room.f.client, "renewed").await;
        for (ask, other) in [(&message, &other_message), (&member, &other_member)] {
            let operation = ask.operation.clone().unwrap();
            let status = Ask::operation_get(&room.cid, &operation);
            let read = ways.ask("signed", &status).await.unwrap();
            let saved = payload_of(&read, "operation.updated");
            assert_eq!(saved["state"], "completed");
            let receipt = payload_of(&ways.ask("signed", ask).await.unwrap(), "ack");
            for way in ENTRIES {
                let read = ways.ask(way, &status).await.unwrap();
                assert_eq!(payload_of(&read, "operation.updated"), saved, "{way}");
                let again = ways.ask(way, ask).await.unwrap();
                assert_eq!(payload_of(&again, "ack"), receipt, "{way}");
                let refused = ways.ask(way, other).await.unwrap_err();
                assert!(
                    refused.contains("409") || refused.contains("conflict"),
                    "{way}: {refused}"
                );
                // The name opens nothing in another conversation.
                let elsewhere = Ask::operation_get("another-conversation", &operation);
                ways.ask(way, &elsewhere).await.unwrap_err();
            }
            assert_eq!(journal::mutations(&room.f, &operation), 1);
        }
        assert_eq!(room.members(), members);
        let read = room.read_by(&room.f.peer).await;
        assert_eq!(read.into_keys().collect::<Vec<_>>(), ["unread-answer"]);
        assert!(room.read_by(&room.bystander).await.is_empty());
        ways.close().await;
        room.f.server.shutdown().await.unwrap();
    }
}
