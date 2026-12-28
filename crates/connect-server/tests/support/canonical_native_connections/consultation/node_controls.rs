//! Installed public Node, Python and browser controls. Physical audio remains
//! with the fixture peers.
use super::*;
use std::{os::unix::fs::PermissionsExt, path::PathBuf, process::Stdio};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout};

struct Process {
    child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    algorithm: String,
    mode: String,
    surface: Surface,
    helpers: usize,
}
static PYTHON_CONSULT_HELPERS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
static PYTHON_CONSULT_WORKERS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
fn python_consult() -> bool {
    std::env::var("CONNECT_GATE6_PYTHON_CONSULT").as_deref() == Ok("1")
}
/// The installed package that drives a scene.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::canonical_native_connections::consultation) enum Surface {
    Node,
    Python,
    /// An actual Chromium page on this transport of the browser package.
    Browser(&'static str),
}
impl Surface {
    /// The browser transport that this variable selects, if any.
    fn browser(variable: &str) -> Option<&'static str> {
        match std::env::var(variable).as_deref() {
            Err(_) => None,
            Ok("webtransport") => Some("webtransport"),
            Ok("wss-webrtc") => Some("wss-webrtc"),
            Ok(other) => panic!("unknown browser transport {other}"),
        }
    }
    /// The consultation lane that the runner selected.
    fn consulting() -> Self {
        match (
            Self::browser("CONNECT_GATE6_BROWSER_CONSULT"),
            python_consult(),
        ) {
            (Some(transport), false) => Self::Browser(transport),
            (None, true) => Self::Python,
            (None, false) => Self::Node,
            _ => panic!("Select exactly one installed SDK consultation lane"),
        }
    }
    pub(in crate::canonical_native_connections::consultation) fn language(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Python => "python",
            Self::Browser(_) => "browser",
        }
    }
    /// The variable that names the installed consumer of this scene.
    fn consumer(self, mode: &str) -> &'static str {
        match (self, scene(mode)) {
            (Self::Node, "consultation") => "CONNECT_GATE6_NODE_CONSULT_CONSUMER",
            (Self::Node, "custody") => "CONNECT_GATE6_NODE_CUSTODY_CONSUMER",
            (Self::Node, "view") => "CONNECT_GATE6_NODE_VIEW_CONSUMER",
            (Self::Node, _) => "CONNECT_GATE6_NODE_MOVEMENT_CONSUMER",
            (Self::Python, "consultation") => "CONNECT_GATE6_PYTHON_CONSULT_CONSUMER",
            (Self::Python, "custody") => "CONNECT_GATE6_PYTHON_CUSTODY_CONSUMER",
            (Self::Python, "view") => "CONNECT_GATE6_PYTHON_VIEW_CONSUMER",
            (Self::Python, _) => "CONNECT_GATE6_PYTHON_MOVEMENT_CONSUMER",
            (Self::Browser(_), _) => "CONNECT_GATE6_BROWSER_CONSUMER",
        }
    }
}
fn scene(mode: &str) -> &'static str {
    match mode {
        "consult" | "return" => "consultation",
        "custody" | "release" => "custody",
        "view" | "view-other" => "view",
        "handoff" | "move" | "move-recovery" => "movement",
        _ => panic!("unknown scene {mode}"),
    }
}
/// Two consumers of one scene run at the same time, each with its own page.
fn page_of(mode: &str) -> usize {
    usize::from(matches!(
        mode,
        "return" | "release" | "move-recovery" | "view-other"
    ))
}
/// Give the server the contacts that the selected browser lane needs.
pub(in crate::canonical_native_connections::consultation) async fn browser_contacts(
    f: Fixture,
) -> Fixture {
    let ports: [std::net::TcpListener; 2] =
        std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    let origins = ports
        .iter()
        .map(|port| format!("http://{}", port.local_addr().unwrap()))
        .collect();
    drop(ports);
    super::groups::handoff::browser_recovery::with_origins(f, origins, true).await
}
/// Like any other fixture, unless the browser lane is selected.
pub(in crate::canonical_native_connections::consultation) async fn contacts(f: Fixture) -> Fixture {
    match Surface::consulting() {
        Surface::Browser(_) => browser_contacts(f).await,
        _ => f,
    }
}
/// The same for a handoff or a device move.
pub(in crate::canonical_native_connections::consultation) async fn movement_contacts(
    f: Fixture,
) -> Fixture {
    match MovementProbe::selected() {
        Some(Surface::Browser(_)) => browser_contacts(f).await,
        _ => f,
    }
}
fn browser_setup(
    f: &Fixture,
    config: &CanonicalClientConfig,
    transport: &str,
    mode: &str,
) -> Value {
    let encoded = |path: &std::path::Path| URL_SAFE_NO_PAD.encode(std::fs::read(path).unwrap());
    let origin = &f.config.webtransport.as_ref().unwrap().allowed_origins[page_of(mode)];
    json!({
        "transport":transport,
        "url":if transport == "webtransport" {&f.server.webtransport_url} else {&f.server.websocket_url},
        "origin_port":url::Url::parse(origin).unwrap().port().unwrap(),
        "certificate":encoded(&f.config.certificate),"identity_id":config.identity_id,
        "device":{"id":config.device_id,"kind":config.device_kind,"platform":config.device_platform},
        "signing":{"algorithm":config.signing_algorithm,"key_id":config.signing_key_id,
            "key":encoded(&config.signing_private_key)},
        "server":{"algorithm":config.server_algorithm,"key_id":config.server_key_id,
            "public_raw":encoded(&config.server_public_key),
            "not_before":config.server_key_not_before.timestamp(),"expires_at":config.server_key_expires_at.timestamp()}
    })
}
impl Process {
    async fn phase(&mut self, expected: &str) -> Value {
        let started = tokio::time::Instant::now();
        let line = tokio::time::timeout(Duration::from_secs(15), self.output.next_line())
            .await
            .unwrap()
            .unwrap()
            .expect("installed SDK phase");
        assert!(line.len() <= 8192);
        let value: Value = serde_json::from_str(&line).unwrap();
        let prefix = format!(
            "installed-{}-{}",
            self.surface.language(),
            scene(&self.mode)
        );
        if value["phase"] == "failed" {
            eprintln!("{prefix}-failure {value}");
        }
        assert_eq!(value["phase"], expected);
        eprintln!(
            "{prefix}-phase {}",
            json!({
                "algorithm": self.algorithm, "phase": expected,
                "seconds": started.elapsed().as_secs_f64(), "deadline_seconds": 15
            })
        );
        value
    }
    async fn request(&mut self, request: Value, expected: &str) -> Value {
        let mut bytes = serde_json::to_vec(&request).unwrap();
        bytes.push(b'\n');
        self.input.write_all(&bytes).await.unwrap();
        self.phase(expected).await
    }
}
pub(in crate::canonical_native_connections::consultation) struct Probe {
    pub reference: Value,
    process: tokio::sync::Mutex<Process>,
}
async fn start(f: &Fixture, token: &str, mode: &str, detail: Value) -> (Process, Value) {
    let config = controller_config(f, token, if mode == "consult" { 901 } else { 902 });
    start_configured(
        f,
        config,
        mode,
        detail,
        Surface::consulting(),
        if mode == "consult" {
            "submitted"
        } else {
            "returned"
        },
    )
    .await
}
async fn start_configured(
    f: &Fixture,
    config: CanonicalClientConfig,
    mode: &str,
    detail: Value,
    surface: Surface,
    initial: &str,
) -> (Process, Value) {
    let python = surface == Surface::Python;
    let browser = match surface {
        Surface::Browser(transport) => browser_setup(f, &config, transport, mode),
        _ => Value::Null,
    };
    let token = config.credential.clone();
    let script = PathBuf::from(std::env::var_os(surface.consumer(mode)).unwrap())
        .canonicalize()
        .unwrap();
    assert!(script.starts_with(
        std::env::current_dir()
            .unwrap()
            .join(".local")
            .canonicalize()
            .unwrap()
    ));
    let project = script.parent().unwrap();
    let label = format!("{mode}-{}", config.signing_key_id);
    let sdk_config = sdk::ClientConfig {
        control: config,
        tenant_id: "tnt_default".parse().unwrap(),
        native_video_feedback: false,
        application: None,
    };
    let native = f.temp.path().join(format!("node-consult-{label}.toml"));
    init::private_write(&native, toml::to_string(&sdk_config).unwrap().as_bytes()).unwrap();
    let pid_file = f.temp.path().join(format!("node-consult-{label}.pids"));
    let wrapper = f.temp.path().join(format!("node-consult-{label}-connect"));
    init::private_write(&wrapper, br#"#!/usr/bin/env python3
import os,sys
with open(os.environ['CONNECT_G6_NODE_PID_FILE'],'a') as stream: stream.write(str(os.getpid())+'\n')
if os.path.exists(os.path.realpath(sys.argv[0])+'.other-version') and 'sdk-stdio' in sys.argv:
    import subprocess
    helper=subprocess.Popen([os.environ['CONNECT_G6_NODE_CONNECT'],*sys.argv[1:]],stdout=subprocess.PIPE)
    for line in helper.stdout:
        sys.stdout.buffer.write(line.replace(b'connect-sdk-helper/4',b'connect-sdk-helper/3'));sys.stdout.buffer.flush()
    sys.exit(helper.wait())
os.execv(os.environ['CONNECT_G6_NODE_CONNECT'],[os.environ['CONNECT_G6_NODE_CONNECT'],*sys.argv[1:]])
"#).unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    if detail["helper"] == "other-version" {
        // The helper of another release: it answers with another profile.
        let mut name = wrapper.clone().into_os_string();
        name.push(".other-version");
        init::private_write(std::path::Path::new(&name), b"").unwrap();
    }
    let input = f.temp.path().join(format!("node-consult-{label}.json"));
    init::private_write(
        &input,
        &serde_json::to_vec(&json!({
            "project":project,"config":native,"executable":wrapper,"pid_file":pid_file,"browser":browser,
            "mode":mode,"detail":detail,"http":format!("http://{}",f.server.http_address.unwrap()),"credential":token
        }))
        .unwrap(),
    )
    .unwrap();
    let stderr = project.join(format!(
        "{}-consult-{mode}-{}-{}.stderr",
        surface.language(),
        f.client.signing_algorithm,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    init::private_write(&stderr, b"").unwrap();
    let mut command = if python {
        let interpreter = PathBuf::from(std::env::var_os("CONNECT_GATE6_PYTHON").unwrap());
        assert!(interpreter.is_absolute() && interpreter.is_file());
        let bin = f.temp.path().join(format!("python-{label}-bin"));
        std::fs::create_dir_all(&bin).unwrap();
        if !bin.join("connect").exists() {
            std::os::unix::fs::symlink(&wrapper, bin.join("connect")).unwrap();
        }
        let mut paths = vec![bin];
        paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
        let mut command = tokio::process::Command::new(interpreter);
        command
            .arg("-I")
            .env("PATH", std::env::join_paths(paths).unwrap())
            .env_remove("PYTHONPATH")
            .env_remove("PYTHONHOME")
            .env_remove("PYTHONUSERBASE");
        command
    } else {
        tokio::process::Command::new("node")
    };
    crate::warm_connect_helper().await;
    let mut child = command
        .arg(&script)
        .arg(input)
        .env("CONNECT_G6_NODE_PID_FILE", &pid_file)
        .env("CONNECT_G6_NODE_CONNECT", env!("CARGO_BIN_EXE_connect"))
        .current_dir(project)
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(std::fs::File::create(&stderr).unwrap()))
        .spawn()
        .unwrap();
    let output = BufReader::new(child.stdout.take().unwrap()).lines();
    let input = child.stdin.take().unwrap();
    let mut process = Process {
        child,
        input,
        output,
        algorithm: f.client.signing_algorithm.clone(),
        mode: mode.into(),
        surface,
        helpers: 1,
    };
    let value = process.phase(initial).await;
    assert!(!std::fs::read_to_string(stderr).unwrap().contains(&token));
    (process, value)
}
pub(super) async fn submit(f: &Fixture, command: &TransitionCommand, token: &str) -> Probe {
    let TransitionIntent::Consult {
        retained_connid,
        private_participants,
        hold_treatment,
    } = &command.intent
    else {
        panic!("consult intent")
    };
    let (process, value) = start(f, token, "consult", json!({
        "cid":command.conversation_id,"sid":command.session_id,"via":command.connection_id,
        "retain":retained_connid,"participants":private_participants,
        "hold":if matches!(hold_treatment, HoldTreatment::Silence) {"silence"} else {"configured-media"},
        "revision":command.expected_revision,"operation_id":command.operation_id
    })).await;
    Probe {
        reference: value["reference"].clone(),
        process: tokio::sync::Mutex::new(process),
    }
}
impl Probe {
    pub(super) async fn completed(&self, f: &Fixture, revision: u64) {
        let mut process = self.process.lock().await;
        let value = process
            .request(
                json!({"action":"completed","revision":revision}),
                "completed",
            )
            .await;
        process.helpers = 2;
        assert_eq!(value["fresh_observation"], true);
        assert_eq!(value["return_without_grant_refused"], true);
        let denied = if process.surface == Surface::Python {
            "python-return-without-grant"
        } else {
            "node-return-without-grant"
        };
        assert_eq!(evidence::reservations(f, denied), 0);
        evidence::attempt(
            f,
            value["record_id"].as_str().unwrap(),
            evidence::Observation::Decoded,
        );
    }
    pub(super) async fn revoked(&self) {
        let value = self
            .process
            .lock()
            .await
            .request(json!({"action":"revoked"}), "revoked")
            .await;
        assert_eq!(value["current_authority_refused"], true);
        assert_eq!(value["http_current_authority_refused"], true);
    }
    pub(super) async fn close(self) {
        let mut process = self.process.into_inner();
        let value = process.request(json!({"action":"close"}), "closed").await;
        assert_eq!(value["mode"], process.mode);
        assert_eq!(value["helpers_joined"], process.helpers);
        if process.surface == Surface::Python && scene(&process.mode) == "consultation" {
            assert_eq!(value["http_workers_joined"], 1);
            PYTHON_CONSULT_HELPERS.fetch_add(process.helpers, std::sync::atomic::Ordering::SeqCst);
            PYTHON_CONSULT_WORKERS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        drop(process.input);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), process.output.next_line())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), process.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}
pub(super) async fn restore(f: &Fixture, token: &str, reference: Value, revision: u64) -> Probe {
    let (process, value) = start(
        f,
        token,
        "return",
        json!({"reference":reference,"revision":revision}),
    )
    .await;
    assert_eq!(value["original_record_recovered"], true);
    Probe {
        reference: value["reference"].clone(),
        process: tokio::sync::Mutex::new(process),
    }
}

/// Read or release a telephone call that the server lost in a restart, in a
/// new process of an installed package. Returns what the caller observed.
pub(in crate::canonical_native_connections::consultation) async fn custody(
    f: &Fixture,
    surface: Surface,
    config: CanonicalClientConfig,
    mode: &str,
    detail: Value,
) -> Value {
    let (initial, clients) = if mode == "custody" {
        ("held", 1)
    } else {
        ("released", 2)
    };
    let (mut process, value) = start_configured(f, config, mode, detail, surface, initial).await;
    process.helpers = clients;
    Probe {
        reference: Value::Null,
        process: tokio::sync::Mutex::new(process),
    }
    .close()
    .await;
    value
}

/// Start a consumer that may not get as far as its first answer. Returns the
/// failure that the installed SDK reported.
pub(in crate::canonical_native_connections::consultation) async fn refused_start(
    f: &Fixture,
    surface: Surface,
    config: CanonicalClientConfig,
    detail: Value,
) -> Value {
    let (mut process, value) = start_configured(f, config, "view", detail, surface, "failed").await;
    drop(process.input);
    let ended = tokio::time::timeout(Duration::from_secs(10), process.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!ended.success());
    value
}
/// One participant's installed SDK, asked for its own view.
pub(in crate::canonical_native_connections::consultation) struct ViewProbe {
    probe: Probe,
    pub connections: Value,
}
impl ViewProbe {
    pub(in crate::canonical_native_connections::consultation) async fn open(
        f: &Fixture,
        surface: Surface,
        config: CanonicalClientConfig,
        mode: &str,
        cid: &str,
    ) -> Self {
        let (process, value) =
            start_configured(f, config, mode, json!({"cid":cid}), surface, "view").await;
        Self {
            probe: Probe {
                reference: Value::Null,
                process: tokio::sync::Mutex::new(process),
            },
            connections: value["connections"].clone(),
        }
    }
    pub(in crate::canonical_native_connections::consultation) async fn ask(
        &self,
        action: &str,
        mut detail: Value,
    ) -> Value {
        detail["action"] = json!(action);
        self.probe
            .process
            .lock()
            .await
            .request(detail, action)
            .await
    }
    pub(in crate::canonical_native_connections::consultation) async fn close(self) {
        self.probe.close().await;
    }
}

static MOVEMENT_HELPERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static MOVEMENT_SERVERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub(in crate::canonical_native_connections::consultation) struct MovementProbe {
    process: Process,
    pub reference: Value,
}
impl MovementProbe {
    pub(in crate::canonical_native_connections::consultation) fn joined() -> (usize, usize) {
        use std::sync::atomic::Ordering;
        (
            MOVEMENT_HELPERS.load(Ordering::SeqCst),
            MOVEMENT_SERVERS.load(Ordering::SeqCst),
        )
    }
    pub(in crate::canonical_native_connections::consultation) fn server_joined() {
        MOVEMENT_SERVERS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    /// The movement lane that the runner selected.
    pub(in crate::canonical_native_connections::consultation) fn selected() -> Option<Surface> {
        let set = |name| std::env::var_os(name).as_deref() == Some(std::ffi::OsStr::new("1"));
        let mut lanes = [
            set("CONNECT_GATE6_NODE_MOVEMENTS").then_some(Surface::Node),
            set("CONNECT_GATE6_PYTHON_MOVEMENTS").then_some(Surface::Python),
            Surface::browser("CONNECT_GATE6_BROWSER_MOVEMENTS").map(Surface::Browser),
        ]
        .into_iter()
        .flatten();
        let lane = lanes.next();
        assert!(
            lanes.next().is_none(),
            "Select exactly one installed SDK movement lane"
        );
        lane
    }
    pub(in crate::canonical_native_connections::consultation) fn enabled() -> bool {
        Self::selected().is_some()
    }
    fn surface() -> Surface {
        Self::selected().expect("an installed SDK movement lane")
    }
    pub(in crate::canonical_native_connections::consultation) async fn register(
        f: &Fixture,
        config: CanonicalClientConfig,
        command: &TransitionCommand,
        consultation: Value,
    ) -> Self {
        assert!(Self::enabled());
        let mode = if matches!(&command.intent, TransitionIntent::Handoff { .. }) {
            "handoff"
        } else {
            "move"
        };
        let (process, _) = start_configured(
            f,
            config,
            mode,
            json!({"command":command,"consultation":consultation}),
            Self::surface(),
            "registered",
        )
        .await;
        Self {
            process,
            reference: Value::Null,
        }
    }
    pub(in crate::canonical_native_connections::consultation) async fn begin(&mut self) {
        let value = self
            .process
            .request(json!({"action":"begin"}), "accepted")
            .await;
        self.reference = value["reference"].clone();
    }
    pub(in crate::canonical_native_connections::consultation) async fn completed(
        mut self,
    ) -> Value {
        let value = self
            .process
            .request(json!({"action":"completed"}), "completed")
            .await;
        self.process.helpers = 2;
        self.close().await;
        value["summary"].clone()
    }
    pub(in crate::canonical_native_connections::consultation) async fn stopped(
        mut self,
        state: connect_protocol::transitions::OperationState,
        original_revoked: bool,
    ) -> Value {
        let value = self
            .process
            .request(
                json!({"action":"stopped","state":state,"original_revoked":original_revoked}),
                "stopped",
            )
            .await;
        self.close().await;
        value
    }
    pub(in crate::canonical_native_connections::consultation) async fn recover_stopped(
        f: &Fixture,
        config: CanonicalClientConfig,
        reference: Value,
        state: connect_protocol::transitions::OperationState,
    ) {
        let (process, value) = start_configured(
            f,
            config,
            "move-recovery",
            json!({"reference":reference,"state":state}),
            Self::surface(),
            "stopped",
        )
        .await;
        assert_eq!(value["state"], serde_json::to_value(state).unwrap());
        assert_eq!(value["certainty"], "recorded");
        Self {
            process,
            reference: Value::Null,
        }
        .close()
        .await;
    }
    async fn close(mut self) {
        let value = self
            .process
            .request(json!({"action":"close"}), "closed")
            .await;
        assert_eq!(value["helpers_joined"], self.process.helpers);
        drop(self.process.input);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), self.process.output.next_line())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), self.process.child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        MOVEMENT_HELPERS.fetch_add(self.process.helpers, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tokio::test]
#[ignore = "Requires installed Node consultation consumer under .local"]
async fn installed_node_consultation_and_return_preserve_actual_private_and_restored_audio() {
    assert_eq!(Surface::consulting(), Surface::Node);
    for algorithm in ["EdDSA", "ES256"] {
        private_candidate_case_with_auxiliary_checks(
            true,
            false,
            false,
            true,
            false,
            None,
            false,
            false,
            Some(Auxiliary::Node(algorithm)),
        )
        .await;
        eprintln!(
            "installed-node-consultation-witness {}",
            json!({"algorithm":algorithm,"audio_case":"restored","current_return_authority":true,"original_record_recovered":true,"helpers_joined":3,"server_joined":true,"physical_peers_drained":true,"media_readers_drained":true})
        );
    }
}

#[tokio::test]
#[ignore = "Requires installed Node consultation consumer under .local"]
async fn installed_node_consultation_return_after_remote_eof_cannot_claim_a_continuing_call() {
    assert_eq!(Surface::consulting(), Surface::Node);
    for algorithm in ["EdDSA", "ES256"] {
        private_candidate_case_with_auxiliary_checks(
            true,
            true,
            false,
            true,
            false,
            None,
            false,
            false,
            Some(Auxiliary::Node(algorithm)),
        )
        .await;
        eprintln!(
            "installed-node-consultation-witness {}",
            json!({"algorithm":algorithm,"audio_case":"remote-ended","current_return_authority":true,"original_record_recovered":true,"helpers_joined":2,"server_joined":true,"physical_peers_drained":true,"media_readers_drained":true})
        );
    }
}

#[tokio::test]
#[ignore = "Requires installed Python consultation consumer and explicit CONNECT_GATE6_PYTHON_CONSULT=1"]
async fn installed_python_consultation_and_return_preserve_actual_private_and_restored_audio() {
    assert!(python_consult());
    use std::sync::atomic::Ordering;
    for algorithm in ["EdDSA", "ES256"] {
        let before = (
            PYTHON_CONSULT_HELPERS.load(Ordering::SeqCst),
            PYTHON_CONSULT_WORKERS.load(Ordering::SeqCst),
        );
        private_candidate_case_with_auxiliary_checks(
            true,
            false,
            false,
            true,
            false,
            None,
            false,
            false,
            Some(Auxiliary::Node(algorithm)),
        )
        .await;
        let helpers = PYTHON_CONSULT_HELPERS.load(Ordering::SeqCst) - before.0;
        let workers = PYTHON_CONSULT_WORKERS.load(Ordering::SeqCst) - before.1;
        assert_eq!((helpers, workers), (3, 2));
        eprintln!(
            "installed-python-consultation-witness {}",
            json!({
                "profile":"python-consultation/1","algorithm":algorithm,"audio_case":"restored",
                "current_return_authority":true,"original_record_recovered":true,"helpers_joined":helpers,
                "http_workers_joined":workers,"server_joined":true,"physical_peers_drained":true,"media_readers_drained":true
            })
        );
    }
}

#[tokio::test]
#[ignore = "Requires installed Python consultation consumer and explicit CONNECT_GATE6_PYTHON_CONSULT=1"]
async fn installed_python_consultation_return_after_remote_eof_cannot_claim_a_continuing_call() {
    assert!(python_consult());
    use std::sync::atomic::Ordering;
    for algorithm in ["EdDSA", "ES256"] {
        let before = (
            PYTHON_CONSULT_HELPERS.load(Ordering::SeqCst),
            PYTHON_CONSULT_WORKERS.load(Ordering::SeqCst),
        );
        private_candidate_case_with_auxiliary_checks(
            true,
            true,
            false,
            true,
            false,
            None,
            false,
            false,
            Some(Auxiliary::Node(algorithm)),
        )
        .await;
        let helpers = PYTHON_CONSULT_HELPERS.load(Ordering::SeqCst) - before.0;
        let workers = PYTHON_CONSULT_WORKERS.load(Ordering::SeqCst) - before.1;
        assert_eq!((helpers, workers), (2, 2));
        eprintln!(
            "installed-python-consultation-witness {}",
            json!({
                "profile":"python-consultation/1","algorithm":algorithm,"audio_case":"remote-ended",
                "current_return_authority":true,"original_record_recovered":true,"helpers_joined":helpers,
                "http_workers_joined":workers,"server_joined":true,"physical_peers_drained":true,"media_readers_drained":true
            })
        );
    }
}

/// The page has its own signed control peer. The Session's audio stays with
/// the native peers, so the page can never be what keeps it alive.
async fn installed_browser_consultation(remote_ended: bool) {
    let Surface::Browser(transport) = Surface::consulting() else {
        panic!("select CONNECT_GATE6_BROWSER_CONSULT=webtransport or wss-webrtc");
    };
    for algorithm in ["EdDSA", "ES256"] {
        private_candidate_case_with_auxiliary_checks(
            true,
            remote_ended,
            false,
            true,
            false,
            None,
            false,
            false,
            Some(Auxiliary::Node(algorithm)),
        )
        .await;
        eprintln!(
            "installed-browser-consultation-witness {}",
            json!({"algorithm":algorithm,"transport":transport,
                "audio_case":if remote_ended {"remote-ended"} else {"restored"},
                "current_return_authority":true,"original_record_recovered":true,"server_joined":true,
                "physical_peers_drained":true,"media_readers_drained":true})
        );
    }
}

#[tokio::test]
#[ignore = "Requires the installed browser package, Chromium and CONNECT_GATE6_BROWSER_CONSULT"]
async fn installed_browser_consultation_and_return_preserve_actual_private_and_restored_audio() {
    installed_browser_consultation(false).await;
}

#[tokio::test]
#[ignore = "Requires the installed browser package, Chromium and CONNECT_GATE6_BROWSER_CONSULT"]
async fn installed_browser_consultation_return_after_remote_eof_cannot_claim_a_continuing_call() {
    installed_browser_consultation(true).await;
}
