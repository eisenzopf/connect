//! Sends the commands, copies the installation after each, and compares what
//! everybody reads before and after the server was away.
use connect_client::{
    application::ApplicationClientConfig,
    canonical::{CanonicalHttpClient, CommandScope, ReplyBatch},
    ClientError,
};
use connect_server::canonical::{CanonicalServerConfig, RunningCanonicalServer};
use connect_store::Scope;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

/// States in which an operation stays.
const ENDED: [&str; 6] = [
    "completed",
    "failed",
    "cancelled",
    "interrupted",
    "unknown",
    "expired",
];
/// Longer than the whole restart, so that no call ends in between.
const GRACE: u32 = 300;

/// Somebody who sends commands and reads.
#[derive(Clone)]
pub struct Person {
    name: &'static str,
    credential: String,
}

/// Everything that one person is told, by the question.
type Reads = BTreeMap<String, Value>;

pub struct Watch {
    config: CanonicalServerConfig,
    http: SocketAddr,
    people: Vec<Person>,
    rooms: Vec<String>,
    /// Who sent an operation, in which conversation, and its name.
    sent: Vec<(Person, Option<String>, String)>,
    commands: usize,
}

/// The place that a command is for.
#[derive(Clone, Default)]
pub struct At<'a> {
    pub room: Option<&'a str>,
    pub call: Option<&'a str>,
    pub revision: Option<u64>,
}

pub fn at<'a>(room: &'a str, revision: Option<u64>) -> At<'a> {
    At {
        room: Some(room),
        call: None,
        revision,
    }
}
pub fn in_call<'a>(room: &'a str, call: &'a str, revision: Option<u64>) -> At<'a> {
    At {
        room: Some(room),
        call: Some(call),
        revision,
    }
}

/// The answer to one command: its operation's record, or the first frame.
pub fn answer(result: connect_client::Result<ReplyBatch>) -> Result<Value, String> {
    let batch = result.map_err(code)?;
    batch.ack().map_err(code)?;
    let record = batch
        .frames
        .iter()
        .rev()
        .find(|frame| frame.kind() == "operation.updated")
        .or(batch.frames.first())
        .unwrap();
    let mut answer = record.original()["payload"].clone();
    // A new conversation is answered with itself, and named by the frame.
    answer["cid"] = record.original()["cid"].clone();
    Ok(answer)
}
/// Every command says in its own way that it was carried out.
fn completed(answer: &Value) -> bool {
    let receipt = &answer["details"]["data"]["receipt"];
    answer["state"] == "completed"
        || receipt["state"] == "completed"
        || answer["opened_at"].is_string()
        || answer["closed_at"].is_string()
}
fn code(error: ClientError) -> String {
    match error {
        ClientError::Application(error) => error.code,
        other => format!("{other:?}"),
    }
}

impl Watch {
    pub fn new(config: &CanonicalServerConfig, server: &RunningCanonicalServer) -> Self {
        // A refused start says which check refused it only in the log.
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_ansi(false)
            .with_test_writer()
            .try_init();
        let mut config = config.clone();
        config.bind = server.address;
        config.http_bind = server.http_address;
        config.session_reconnect_grace_seconds = GRACE;
        Self {
            config,
            http: server.http_address.unwrap(),
            people: Vec::new(),
            rooms: Vec::new(),
            sent: Vec::new(),
            commands: 0,
        }
    }

    /// Somebody who may do everything that their place in a conversation
    /// allows, and is no operator.
    pub fn person(
        &mut self,
        server: &RunningCanonicalServer,
        name: &'static str,
        identity: &str,
    ) -> Person {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        let more = [
            "conversation.participant.add",
            "conversation.participant.update",
            "conversation.participant.remove",
            "conversation.close",
            "operation.cancel",
            "operation.reconcile",
            "connection.replace",
        ];
        scope.operations.extend(more.map(str::to_owned));
        let until = chrono::Utc::now().timestamp() + 3600;
        let key = server.store.issue(identity, scope, until);
        self.reader(name, &key.unwrap().token)
    }

    /// Somebody who signs in with this credential reads as well.
    pub fn reader(&mut self, name: &'static str, credential: &str) -> Person {
        let person = Person {
            name,
            credential: credential.into(),
        };
        self.people.push(person.clone());
        person
    }

    pub fn room(&mut self, cid: &str) {
        self.rooms.push(cid.into());
    }

    async fn client(&self, person: &Person) -> connect_client::Result<CanonicalHttpClient> {
        CanonicalHttpClient::open(ApplicationClientConfig {
            endpoint: self.http,
            credential: person.credential.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 10_000,
        })
        .await
    }

    /// Every conversation that somebody is told of.
    async fn conversations(&self, person: &Person) -> Result<Value, String> {
        let mut client = self.client(person).await.map_err(code)?;
        let all = client.request_value("conversation.list", json!({}), CommandScope::default());
        let all = all.await.map_err(code)?;
        all.ack().map_err(code)?;
        let told = all.frames.iter().map(|frame| {
            let frame = frame.original();
            json!([frame["cid"], frame["payload"]])
        });
        Ok(told.collect())
    }

    async fn tell(
        &self,
        person: &Person,
        kind: &str,
        operation: Option<&str>,
        place: &At<'_>,
        payload: Value,
    ) -> Result<Value, String> {
        let scope = CommandScope {
            conversation_id: place.room.map(str::to_owned),
            session_id: place.call.map(str::to_owned),
            connection_id: None,
            operation_id: operation.map(str::to_owned),
            expected_revision: place.revision,
        };
        let mut client = self.client(person).await.map_err(code)?;
        answer(client.request_value(kind, payload, scope).await)
    }

    /// The command is carried out.
    pub async fn done(
        &mut self,
        person: &Person,
        kind: &str,
        operation: &str,
        place: At<'_>,
        payload: Value,
    ) -> Value {
        let label = format!("{kind} {operation}, done");
        let record = self
            .tell(person, kind, Some(operation), &place, payload)
            .await
            .unwrap_or_else(|code| panic!("{label}: {code}"));
        assert!(completed(&record), "{label}: {record}");
        self.sent(person, place.room, operation);
        self.starts_after(&label).await;
        record
    }

    /// The command is refused with this code.
    pub async fn refused(
        &mut self,
        person: &Person,
        kind: &str,
        operation: &str,
        place: At<'_>,
        payload: Value,
        expected: &str,
    ) {
        let label = format!("{kind} {operation}, refused");
        let answer = self
            .tell(person, kind, Some(operation), &place, payload)
            .await;
        assert_eq!(
            answer.as_ref().err().map(String::as_str),
            Some(expected),
            "{label}: {answer:?}"
        );
        self.sent(person, place.room, operation);
        self.starts_after(&label).await;
    }

    /// The command fails, because its record cannot be saved. Afterwards the
    /// same command under the same name is carried out.
    pub async fn fails_then_done(
        &mut self,
        person: &Person,
        kind: &str,
        operation: &str,
        place: At<'_>,
        payload: Value,
    ) -> Value {
        let label = format!("{kind} {operation}, failed");
        let fault = self.saves_nothing();
        let answer = self
            .tell(person, kind, Some(operation), &place, payload.clone())
            .await;
        fault.end();
        assert!(
            !answer.as_ref().is_ok_and(completed),
            "{label}: completed without a record: {answer:?}"
        );
        self.starts_after(&label).await;
        self.done(person, kind, operation, place, payload).await
    }

    /// A question with this answer. It is asked again after the restarts.
    pub async fn read(&self, person: &Person, kind: &str, place: At<'_>, payload: Value) -> Value {
        self.tell(person, kind, None, &place, payload)
            .await
            .unwrap_or_else(|code| panic!("{kind} by {}: {code}", person.name))
    }

    /// Something else was done, for instance by a device or a phone.
    pub async fn did(&mut self, person: &Person, room: &str, operation: &str, label: &str) {
        self.sent(person, Some(room), operation);
        self.starts_after(&format!("{operation}, {label}")).await;
    }

    fn sent(&mut self, person: &Person, room: Option<&str>, operation: &str) {
        let same = |(_, _, name): &(Person, Option<String>, String)| name == operation;
        if !self.sent.iter().any(same) {
            self.sent
                .push((person.clone(), room.map(str::to_owned), operation.into()));
        }
    }

    /// Until `end`, the journal takes no record.
    pub fn saves_nothing(&self) -> Fault {
        let c = rusqlite::Connection::open(&self.config.database).unwrap();
        c.busy_timeout(Duration::from_secs(5)).unwrap();
        c.execute_batch(
            "CREATE TRIGGER saves_nothing BEFORE INSERT ON durable_journal_facts
             BEGIN SELECT RAISE(ABORT,'saves nothing'); END;",
        )
        .unwrap();
        Fault(c)
    }

    /// The revision of the member list, as the caller reads it.
    pub async fn members(&self, person: &Person, cid: &str) -> u64 {
        let items = self.items(person, cid).await.unwrap();
        let room = items.iter().find(|item| item["kind"] == "conversation");
        room.unwrap()["data"]["revision"].as_u64().unwrap()
    }

    /// The revision of a call, as the caller reads it.
    pub async fn call_revision(&self, person: &Person, cid: &str, call: &str) -> u64 {
        let items = self.items(person, cid).await.unwrap();
        let of = |item: &&Value| item["kind"] == "session" && item["data"]["id"] == call;
        let item = items.iter().find(of);
        let item = item.unwrap_or_else(|| panic!("no call {call} in {items:?}"));
        item["data"]["topology_revision"].as_u64().unwrap()
    }

    /// Everything in a conversation. A device is gone after a restart, and
    /// what it was connected to is no record.
    async fn items(&self, person: &Person, cid: &str) -> Result<Vec<Value>, String> {
        let mut items = self.everything(person, cid).await?;
        items.retain(|item| item["kind"] != "connection" && item["kind"] != "stream");
        for item in &mut items {
            // Whether others are connected right now.
            item["data"].as_object_mut().unwrap().remove("alone");
        }
        Ok(items)
    }

    /// The revision of a connected device's streams.
    pub async fn stream_revision(&self, person: &Person, cid: &str, connection: &str) -> u64 {
        let items = self.everything(person, cid).await.unwrap();
        let item = items
            .iter()
            .find(|item| item["data"]["connection_id"] == connection)
            .unwrap_or_else(|| panic!("no {connection} in {items:?}"));
        item["data"]["stream_revision"].as_u64().unwrap()
    }

    async fn everything(&self, person: &Person, cid: &str) -> Result<Vec<Value>, String> {
        let mut items = Vec::new();
        let mut page = json!({"limit":100});
        loop {
            let next = self
                .tell(person, "conversation.get", None, &at(cid, None), page)
                .await?;
            items.extend(next["items"].as_array().unwrap().iter().cloned());
            if next["has_more"] != true {
                return Ok(items);
            }
            page = json!({"limit":100,"page":next["next_page"]});
        }
    }

    /// What everybody is told: their conversations, what each holds, its
    /// messages, and every operation. A refusal is an answer too.
    async fn reads(&self) -> Reads {
        let told = |answer: Result<Value, String>| {
            answer.unwrap_or_else(|code| json!({ "refused": code }))
        };
        let mut all = Reads::new();
        for person in &self.people {
            let name = person.name;
            let list = self.conversations(person).await;
            all.insert(format!("{name}: conversations"), told(list));
            for cid in &self.rooms {
                let items = self.items(person, cid).await.map(Value::from);
                all.insert(format!("{name}: {cid}"), told(items));
                for (kind, query) in [
                    ("message.history", json!({"limit":100})),
                    ("conversation.subscribe", json!({"live":false,"limit":1})),
                ] {
                    let answer = self.tell(person, kind, None, &at(cid, None), query).await;
                    // Where the journal stands now is no record of anybody.
                    let answer = match kind {
                        "message.history" => answer,
                        _ => answer.map(|_| json!("allowed")),
                    };
                    all.insert(format!("{name}: {cid} {kind}"), told(answer));
                }
            }
            for (_, room, operation) in &self.sent {
                let place = At {
                    room: room.as_deref(),
                    ..Default::default()
                };
                let ask = json!({ "operation_id": operation });
                let record = self.tell(person, "operation.get", None, &place, ask).await;
                all.insert(format!("{name}: operation {operation}"), told(record));
            }
        }
        all
    }

    /// Copy the installation as it is at this moment, and start on the copy.
    async fn starts_after(&mut self, label: &str) {
        self.commands += 1;
        let copy = tempfile::tempdir().unwrap();
        let mut config = self.config.clone();
        config.database = image(&self.config.database, copy.path());
        config.bind = "127.0.0.1:0".parse().unwrap();
        config.http_bind = None;
        // The copy must not speak to the real phone.
        config.telephone = None;
        match RunningCanonicalServer::start(config).await {
            Ok(server) => server.shutdown().await.unwrap_or_else(|error| {
                panic!("after [{label}] the started copy did not stop: {error:#}")
            }),
            Err(error) if std::env::var_os("KEEP_COPY").is_some() => panic!(
                "the server does not start after [{label}]: {error:#} {}",
                copy.keep().display()
            ),
            Err(error) => panic!("the server does not start after [{label}]: {error:#}"),
        }
    }

    /// Stop, start, kill and start the server itself. Everybody reads the
    /// same each time, and can go on.
    pub async fn restarts(self, stop: impl std::future::Future<Output = ()>) {
        let before = self.reads().await;
        let ended = |(question, answer): (&String, &Value)| {
            !question.contains(": operation ")
                || answer.get("refused").is_some()
                || ENDED.contains(&answer["state"].as_str().unwrap_or_default())
        };
        for read in &before {
            assert!(ended(read), "{} has not ended: {}", read.0, read.1);
        }
        stop.await;
        let mut process = serve(&self.config).await;
        same(&before, &self.reads().await, "after a normal stop");
        process.kill().await.unwrap();
        process = serve(&self.config).await;
        same(&before, &self.reads().await, "after a kill");
        // It is a server that works, and not only one that reads.
        let person = self.people[0].clone();
        let new = json!({"tenant_id":"tnt_default","policy":"persistent"});
        self.tell(
            &person,
            "conversation.create",
            Some("afterwards"),
            &At::default(),
            new,
        )
        .await
        .expect("a new conversation after the restarts");
        process.kill().await.unwrap();
        println!("{} commands, each followed by a start", self.commands);
    }
}

fn same(before: &Reads, after: &Reads, when: &str) {
    let mut changed = Vec::new();
    for (question, answer) in before {
        let now = &after[question];
        if now != answer {
            changed.push(format!("{question}\n  before: {answer}\n  now:    {now}"));
        }
    }
    assert!(changed.is_empty(), "{when}:\n{}", changed.join("\n"));
}

/// While it lives, the journal takes no record.
pub struct Fault(rusqlite::Connection);
impl Fault {
    pub fn end(self) {
        self.0.execute_batch("DROP TRIGGER saves_nothing").unwrap();
    }
}

/// The server stops normally, with nothing left undone.
pub async fn stop(server: RunningCanonicalServer) {
    server.shutdown().await.expect("the server stops normally");
}

/// The state file with what is still in its log, and the files beside it.
/// The open read keeps the log from being reused while it is copied.
fn image(database: &Path, into: &Path) -> PathBuf {
    let mut reader = rusqlite::Connection::open(database).unwrap();
    reader.busy_timeout(Duration::from_secs(5)).unwrap();
    let read = reader.transaction().unwrap();
    read.query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
        r.get::<_, i64>(0)
    })
    .unwrap();
    let name = database.file_name().unwrap().to_str().unwrap();
    for suffix in ["", "-wal", ".durable-installation"] {
        let from = database.with_file_name(format!("{name}{suffix}"));
        if from.exists() {
            std::fs::copy(from, into.join(format!("{name}{suffix}"))).unwrap();
        }
    }
    // A file of a record is written before the journal names it.
    let blobs = into.join("state.blobs");
    std::fs::create_dir(&blobs).unwrap();
    std::fs::set_permissions(&blobs, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    for file in std::fs::read_dir(database.with_file_name("state.blobs"))
        .into_iter()
        .flatten()
    {
        let file = file.unwrap();
        // One that is being written has another name until it is whole.
        if let Err(error) = std::fs::copy(file.path(), blobs.join(file.file_name())) {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
        }
    }
    into.join(name)
}

/// The installation as its own `connect serve` process, which can be killed.
async fn serve(config: &CanonicalServerConfig) -> tokio::process::Child {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let path = config.database.with_file_name("served.toml");
    let log = config.database.with_file_name("served.log");
    std::fs::write(&path, toml::to_string(config).unwrap()).unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args(["serve", "--config"])
        .arg(&path)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready = async {
        while let Ok(Some(line)) = lines.next_line().await {
            if line.starts_with("http_json=") {
                return true;
            }
        }
        false
    };
    let ready = tokio::time::timeout(Duration::from_secs(60), ready).await;
    assert!(
        matches!(ready, Ok(true)),
        "the server does not start: {}",
        std::fs::read_to_string(&log).unwrap_or_default()
    );
    // Keep reading, so that the process never waits for this pipe.
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    child
}
