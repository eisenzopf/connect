//! One running server, four sign-ins and the installed Python consumer.
//!
//! The consumer only spells the calls. Every answer is judged here, against
//! the same operation sent over HTTP with the same sign-in.
use super::*;
use connect_client::{
    application::ApplicationClientConfig,
    canonical::CanonicalHttpClient,
    conversations::CreateRequest,
    sdk,
};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout};
#[path = "sdk_http_python/availability.rs"]
mod availability;
#[path = "sdk_http_python/calls.rs"]
mod calls;
#[path = "sdk_http_python/calls_held.rs"]
mod calls_held;
#[path = "sdk_http_python/contacts.rs"]
mod contacts;
#[path = "sdk_http_python/context.rs"]
mod context;
#[path = "sdk_http_python/conversations.rs"]
mod conversations;
#[path = "sdk_http_python/directory.rs"]
mod directory;
#[path = "sdk_http_python/files.rs"]
mod files;
#[path = "sdk_http_python/inbox.rs"]
mod inbox;
#[path = "sdk_http_python/membership.rs"]
mod membership;
#[path = "sdk_http_python/receipts.rs"]
mod receipts;
#[path = "sdk_http_python/tasks.rs"]
mod tasks;
#[path = "sdk_http_python/wave3.rs"]
mod wave3;

const IGNORED: &str = "CONNECT_GATE6_PYTHON_APPLICATION";

/// Set to `files-finish` for one run that must fail: `Conversation.files.finish`
/// then sends the delete operation, in a temporary copy of the installed
/// package, and `python_sdk_files_functions_match_http` turns red. A counting
/// run must not have it set.
const PLANT: &str = "CONNECT_GATE6_PYTHON_APPLICATION_PLANT";

/// Copies the installed package beside the test's other temporary files,
/// plants the one fault in the copy and answers a starter that puts the copy
/// before the installed package and then runs the consumer unchanged.
fn planted(interpreter: &Path, consumer: &Path, temp: &Path) -> PathBuf {
    let found = std::process::Command::new(interpreter)
        .args(["-I", "-c", "import connect_sdk, os; print(os.path.dirname(connect_sdk.__file__))"])
        .output()
        .unwrap();
    assert!(found.status.success(), "the installed package was not found");
    let installed = PathBuf::from(String::from_utf8(found.stdout).unwrap().trim());
    let copies = temp.join("planted-package");
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                if entry.file_name() != "__pycache__" {
                    copy(&entry.path(), &to.join(entry.file_name()));
                }
            } else {
                std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
            }
        }
    }
    copy(&installed, &copies.join("connect_sdk"));
    let module = copies.join("connect_sdk").join("sdk_application.py");
    let source = std::fs::read_to_string(&module).unwrap();
    let (right, wrong) = (r#"{"op": "artifact_finish", "request_id""#, r#"{"op": "artifact_delete", "request_id""#);
    assert_eq!(source.matches(right).count(), 1, "the line to plant the fault in");
    std::fs::write(&module, source.replace(right, wrong)).unwrap();
    let starter = temp.join("planted-consumer.py");
    std::fs::write(
        &starter,
        format!(
            "import runpy, sys\nsys.path.insert(0, {copies:?})\n# the consumer accepts a package only below the prefix\nsys.prefix = {copies:?}\nimport connect_sdk\nassert connect_sdk.__file__.startswith({copies:?})\nsys.argv[0] = {consumer:?}\nrunpy.run_path({consumer:?}, run_name=\"__main__\")\n",
            copies = copies.to_str().unwrap(),
            consumer = consumer.to_str().unwrap(),
        ),
    )
    .unwrap();
    starter
}

/// What the package told its caller about a refused call.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Refusal {
    pub(super) kind: String,
    pub(super) certainty: String,
    pub(super) problem: Option<(u64, String, String)>,
    /// The id, name and conversation the package names a refused change by.
    pub(super) operation: Value,
    pub(super) text: String,
}
pub(super) struct Stage {
    pub(super) f: Fixture,
    http: reqwest::Client,
    base: String,
    credentials: std::collections::BTreeMap<&'static str, String>,
    pub(super) identities: std::collections::BTreeMap<&'static str, String>,
    child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    pub(super) functions: Vec<String>,
    called: std::collections::BTreeSet<String>,
    /// What a print of the last result would have held, when asked for.
    pub(super) shown: Option<String>,
}
fn wide() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend(
        [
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
        ]
        .map(String::from),
    );
    scope
}
impl Stage {
    pub(super) async fn start() -> Self {
        Self::start_with_chunk_bound(None).await
    }
    /// The same stage on a server whose configured chunk bound is not the
    /// default (32 KiB): the server is started again with that one limit
    /// before anybody signs in.
    pub(super) async fn start_with_chunk_bound(bytes: Option<u32>) -> Self {
        let mut f = Fixture::with_native_end_scope("EdDSA", 16).await;
        if let Some(bytes) = bytes {
            f.server.shutdown().await.unwrap();
            f.config.limits.artifact_chunk_bytes = bytes;
            f.server = RunningCanonicalServer::start(f.config.clone()).await.unwrap();
            f.client.endpoint = f.server.address;
            f.peer.endpoint = f.server.address;
        }
        Self::on(f, Vec::new(), &[]).await
    }
    /// The stage on a server the test prepared, with further sign-ins.
    /// `administrators` names those that sign in with the administrative
    /// client of the package.
    pub(super) async fn on(
        f: Fixture,
        further: Vec<(&'static str, String, Scope)>,
        administrators: &[&str],
    ) -> Self {
        assert_eq!(
            std::env::var(IGNORED).as_deref(),
            Ok("1"),
            "set {IGNORED}=1 and the installed consumer"
        );
        let operator = f.server.store.authenticate(&f.admin).unwrap().identity_id;
        let member = f.client.identity_id.clone();
        let peer = f.peer.identity_id.clone();
        // The same person as `member`, signed in without any of the rights
        // these functions need.
        let narrow = Scope {
            operations: vec!["conversation.get".into()],
            recipients: vec!["*".into()],
        };
        let mut parties = vec![
            ("member", member.clone(), wide()),
            ("narrow", member, narrow),
            ("peer", peer, wide()),
            ("outsider", operator, wide()),
        ];
        parties.extend(further);
        let mut credentials = std::collections::BTreeMap::new();
        let mut identities = std::collections::BTreeMap::new();
        let mut clients = serde_json::Map::new();
        for (index, (name, identity, scope)) in parties.into_iter().enumerate() {
            let control = super::canonical_native_connections::party_with_scope(
                &f,
                &identity,
                index + 1,
                vec!["data".into()],
                scope,
            );
            let config = sdk::ClientConfig {
                application: Some(ApplicationClientConfig {
                    endpoint: f.server.http_address.unwrap(),
                    credential: control.credential.clone(),
                    expires_at: chrono::Utc::now() + chrono::Duration::minutes(9),
                    timeout_ms: 5000,
                }),
                tenant_id: "tnt_default".parse().unwrap(),
                native_video_feedback: false,
                control: control.clone(),
            };
            let path = f.temp.path().join(format!("python-application-{name}.toml"));
            init::private_write(&path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
            clients.insert(name.into(), json!(path));
            credentials.insert(name, control.credential);
            identities.insert(name, identity);
        }
        let script = PathBuf::from(
            std::env::var_os("CONNECT_GATE6_PYTHON_APPLICATION_CONSUMER").unwrap(),
        )
        .canonicalize()
        .unwrap();
        let project = script.parent().unwrap();
        let interpreter = PathBuf::from(std::env::var_os("CONNECT_GATE6_PYTHON").unwrap());
        assert!(interpreter.is_absolute() && interpreter.is_file());
        let spec = f.temp.path().join("python-application.json");
        init::private_write(
            &spec,
            &serde_json::to_vec(&json!({"project":project,"clients":clients,"administrators":administrators,
                "executable":env!("CARGO_BIN_EXE_connect")}))
            .unwrap(),
        )
        .unwrap();
        let stderr = f.temp.path().join("python-application.stderr");
        // The freeze step's proof that this program can fail: with the
        // switch set the consumer runs against a COPY of the installed
        // package in which one function sends another operation. The
        // installed package and the consumer are not touched.
        let started = match std::env::var(PLANT).ok().as_deref() {
            None | Some("") => script.clone(),
            Some("files-finish") => planted(&interpreter, &script, f.temp.path()),
            Some(other) => panic!("{PLANT} knows the fault files-finish only, not {other}"),
        };
        let mut child = tokio::process::Command::new(interpreter)
            .arg("-I")
            .arg(&started)
            .arg(spec)
            .current_dir(project)
            .env_remove("PYTHONPATH")
            .env_remove("PYTHONHOME")
            .env_remove("PYTHONUSERBASE")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(std::fs::File::create(stderr).unwrap()))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stage = Self {
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
            base: format!("http://{}", f.server.http_address.unwrap()),
            credentials,
            identities,
            input: child.stdin.take().unwrap(),
            output: BufReader::new(child.stdout.take().unwrap()).lines(),
            child,
            functions: Vec::new(),
            called: Default::default(),
            shown: None,
            f,
        };
        let ready = stage.line("ready").await;
        stage.functions = serde_json::from_value(ready["functions"].clone()).unwrap();
        stage
    }
    async fn line(&mut self, phase: &str) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(30), self.output.next_line())
            .await
            .expect("the consumer answers in time")
            .unwrap();
        let Some(line) = line else {
            panic!(
                "the consumer ended: {}",
                std::fs::read_to_string(self.f.temp.path().join("python-application.stderr"))
                    .unwrap_or_default()
            )
        };
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["phase"], phase, "{value}");
        value
    }
    /// One call of one named function of the installed package.
    pub(super) async fn call(
        &mut self,
        who: &str,
        function: &str,
        arguments: Value,
    ) -> Result<Value, Refusal> {
        assert!(
            self.functions.iter().any(|name| name == function),
            "the consumer does not spell {function}"
        );
        self.called.insert(function.into());
        let mut bytes = serde_json::to_vec(
            &json!({"action":"call","as":who,"function":function,"arguments":arguments}),
        )
        .unwrap();
        self.answer(bytes).await
    }
    /// One call whose result holds a secret: also asks what a print or a log
    /// line of the result would show, and refuses every secret in it.
    pub(super) async fn call_secret(
        &mut self,
        who: &str,
        function: &str,
        arguments: Value,
        secrets: impl Fn(&Value) -> Vec<String>,
    ) -> Result<Value, Refusal> {
        assert!(self.functions.iter().any(|name| name == function), "the consumer does not spell {function}");
        self.called.insert(function.into());
        let bytes = serde_json::to_vec(
            &json!({"action":"call","as":who,"function":function,"arguments":arguments,"show":true}),
        )
        .unwrap();
        let value = self.answer(bytes).await?;
        let shown = self.shown.take().expect("what a print shows");
        for secret in secrets(&value) {
            assert!(secret.len() >= 16, "a real secret");
            assert!(!shown.contains(&secret), "{function} shows its secret when printed");
        }
        Ok(value)
    }
    /// Closes one client whose sign-in the test has revoked; its goodbye may
    /// be refused.
    pub(super) async fn forget(&mut self, who: &str) {
        let mut bytes = serde_json::to_vec(&json!({"action":"forget","as":who})).unwrap();
        bytes.push(b'\n');
        self.input.write_all(&bytes).await.unwrap();
        self.line("forgotten").await;
    }
    /// A line of the helper that no function of the package writes, sent
    /// through the client's own helper process.
    pub(super) async fn helper_line(&mut self, who: &str, line: Value) -> Result<Value, Refusal> {
        let bytes = serde_json::to_vec(&json!({"action":"helper-line","as":who,"line":line})).unwrap();
        self.answer(bytes).await
    }
    async fn answer(&mut self, mut bytes: Vec<u8>) -> Result<Value, Refusal> {
        bytes.push(b'\n');
        self.input.write_all(&bytes).await.unwrap();
        let answer = self.line("answer").await;
        if let Some(value) = answer.get("ok") {
            self.shown = answer["shown"].as_str().map(str::to_owned);
            return Ok(value.clone());
        }
        let error = &answer["error"];
        Err(Refusal {
            kind: error["kind"].as_str().unwrap().into(),
            certainty: error["certainty"].as_str().unwrap().into(),
            problem: error["problem"].as_object().map(|problem| {
                (
                    problem["code"].as_u64().unwrap(),
                    problem["category"].as_str().unwrap().into(),
                    problem["reason"].as_str().unwrap().into(),
                )
            }),
            operation: error["operation"].clone(),
            text: error["text"].as_str().unwrap().into(),
        })
    }
    /// A JSON route other than `/v1/operations` over HTTP, without any SDK:
    /// the status and the answer.
    pub(super) async fn http_route(&self, who: &str, path: &str, body: Value) -> (u16, Value) {
        let response = self
            .http
            .post(format!("{}{path}", self.base))
            .bearer_auth(self.credential(who))
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap())
    }
    pub(super) fn credential(&self, who: &str) -> &str {
        &self.credentials[who]
    }
    /// The same operation over HTTP, without any SDK.
    pub(super) async fn http(&self, who: &str, operation: Value) -> Result<Value, (String, String)> {
        let response = self
            .http
            .post(format!("{}/v1/operations", self.base))
            .bearer_auth(self.credential(who))
            .json(&operation)
            .send()
            .await
            .unwrap();
        let value: Value = response.json().await.unwrap();
        assert_eq!(value["profile"], "connect-control/1", "{value}");
        match value["result"].get("Ok") {
            Some(outcome) => Ok(outcome.clone()),
            None => Err((
                value["result"]["Err"]["code"].as_str().unwrap().into(),
                value["result"]["Err"]["message"].as_str().unwrap().into(),
            )),
        }
    }
    /// The status the server gives an operation over HTTP, whatever its body.
    pub(super) async fn raw_operation(&self, who: &str, operation: Value) -> u16 {
        self.http
            .post(format!("{}/v1/operations", self.base))
            .bearer_auth(self.credential(who))
            .json(&operation)
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    }
    /// A byte route over HTTP, without any SDK: the status, the body, and for
    /// a download the server's offset and end marks.
    pub(super) async fn http_bytes(
        &self,
        who: &str,
        put: Option<&[u8]>,
        path_and_query: &str,
    ) -> Result<(Vec<u8>, Option<(u64, bool)>), String> {
        let address = format!("{}{path_and_query}", self.base);
        let request = match put {
            Some(body) => self.http.put(address).body(body.to_vec()),
            None => self.http.get(address),
        };
        let response = request
            .header("content-type", "application/octet-stream")
            .bearer_auth(self.credential(who))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let marks = response
            .headers()
            .get("x-connect-offset")
            .map(|offset| {
                (
                    offset.to_str().unwrap().parse().unwrap(),
                    response.headers()["x-connect-eof"] == "true",
                )
            });
        let body = response.bytes().await.unwrap().to_vec();
        if status == 200 {
            return Ok((body, marks));
        }
        let value: Value = serde_json::from_slice(&body).unwrap();
        Err(value["result"]["Err"]["code"].as_str().unwrap().into())
    }
    /// A refusal on a byte route, compared as `refused_as_http` compares.
    pub(super) async fn refused_as_http_bytes(
        &mut self,
        who: &str,
        function: &str,
        arguments: Value,
        put: Option<&[u8]>,
        path_and_query: &str,
        code: &str,
    ) -> Refusal {
        let refusal = self
            .call(who, function, arguments)
            .await
            .expect_err(function);
        let http = self
            .http_bytes(who, put, path_and_query)
            .await
            .expect_err(function);
        assert_eq!(http, code, "{function} over HTTP");
        let public = connect_protocol::canonical_http::Problem::from_error(
            &connect_protocol::Error::new(code, "compared"),
        );
        assert_eq!(
            refusal.problem,
            Some((u64::from(public.code), public.category, public.reason)),
            "{function}: {refusal:?}"
        );
        assert_eq!(
            refusal.certainty,
            if put.is_some() { "refused" } else { "read-only" },
            "{function}: {refusal:?}"
        );
        refusal
    }
    /// An operation over HTTP that answers later, for work the test holds up.
    pub(super) fn http_later(&self, who: &str, operation: Value) -> tokio::task::JoinHandle<Value> {
        let request = self
            .http
            .post(format!("{}/v1/operations", self.base))
            .bearer_auth(self.credential(who))
            .json(&operation);
        tokio::spawn(async move { request.send().await.unwrap().json::<Value>().await.unwrap() })
    }
    /// A read: the package's answer is the data that HTTP gives for `operation`.
    pub(super) async fn reads_as_http(
        &mut self,
        who: &str,
        function: &str,
        arguments: Value,
        operation: Value,
        kind: &str,
    ) -> Value {
        let sdk = self
            .call(who, function, arguments)
            .await
            .unwrap_or_else(|refusal| panic!("{function}: {refusal:?}"));
        let http = self.http(who, operation).await.unwrap();
        assert_eq!(http["kind"], kind, "{function}");
        assert_eq!(sdk, http["data"], "{function}");
        sdk
    }
    /// A refusal by the server: the package hands on the public problem that
    /// the server's own code stands for, and says the call was refused.
    pub(super) async fn refused_as_http(
        &mut self,
        who: &str,
        function: &str,
        arguments: Value,
        operation: Value,
        code: &str,
    ) -> Refusal {
        let changing = operation.get("request_id").is_some()
            || operation["op"] == "membership"
            || operation["request"]["command"].get("request_id").is_some();
        let refusal = self
            .call(who, function, arguments)
            .await
            .expect_err(function);
        let (http, _) = self.http(who, operation.clone()).await.expect_err(function);
        assert_eq!(http, code, "{function} over HTTP");
        let public = connect_protocol::canonical_http::Problem::from_error(
            &connect_protocol::Error::new(code, "compared"),
        );
        assert_eq!(
            refusal.problem,
            Some((u64::from(public.code), public.category, public.reason)),
            "{function}: {refusal:?}"
        );
        assert_eq!(
            refusal.certainty,
            if changing { "refused" } else { "read-only" },
            "{function}: {refusal:?}"
        );
        if let Some(id) = operation.get("request_id") {
            assert_eq!(
                refusal.operation,
                json!({"id":id,"command":operation["op"],"conversation_id":operation.get("conversation_id")}),
                "{function}"
            );
        } else if !changing {
            assert_eq!(refusal.operation, Value::Null, "{function}");
        }
        refusal
    }
    /// Wrong input that the package refuses itself: nothing is sent.
    pub(super) async fn not_sent(&mut self, function: &str, arguments: Value) {
        let refusal = self
            .call("member", function, arguments)
            .await
            .expect_err(function);
        assert_eq!(
            (refusal.kind.as_str(), refusal.certainty.as_str(), &refusal.problem),
            ("validation", "not-submitted", &None),
            "{function}"
        );
    }
    /// A text message from `who` to everybody, sent without the package.
    pub(super) async fn message(&self, who: &str, cid: &str, id: &str, text: &str) -> String {
        use connect_protocol::messages::{MessageAudience, MessageDraft};
        self.control(who)
            .await
            .send_message(&format!("{id}-send"), cid, id, MessageDraft::text(MessageAudience::all(), text))
            .await
            .unwrap()
            .message_id
    }
    pub(super) async fn conversation(&self, id: &str, others: &[&str]) -> String {
        let mut control = self.control("member").await;
        let mut request = CreateRequest::persistent(
            others.iter().map(|name| self.identities[name].clone()).collect(),
        );
        request.tenant_id = Some("tnt_default".to_owned());
        control.create_conversation(id, request).await.unwrap().id
    }
    pub(super) async fn control(&self, who: &str) -> CanonicalHttpClient {
        CanonicalHttpClient::open(ApplicationClientConfig {
            endpoint: self.f.server.http_address.unwrap(),
            credential: self.credential(who).into(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(9),
            timeout_ms: 5000,
        })
        .await
        .unwrap()
    }
    /// Ends the consumer and says which functions the group called.
    pub(super) async fn finish(mut self, group: &[&str]) {
        let called: Vec<&str> = self.called.iter().map(String::as_str).collect();
        let mut expected = group.to_vec();
        expected.sort_unstable();
        assert_eq!(called, expected, "every function of the group is called");
        self.input.write_all(b"{\"action\":\"close\"}\n").await.unwrap();
        self.line("closed").await;
        assert!(
            tokio::time::timeout(Duration::from_secs(10), self.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        self.f.server.shutdown().await.unwrap();
    }
}
