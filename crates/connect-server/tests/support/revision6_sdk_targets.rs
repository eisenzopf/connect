//! Revision 6 shared methods (conversation.close, message.history,
//! message.read) and solo admission through the Rust, Node and Python SDKs
//! against the real canonical server, with allowed and then revoked
//! credentials. Node and Python use the repository build of each SDK and the
//! managed helper of this build. Evidence for ALIGN-013 and ALIGN-018.
use super::*;
use connect_client::{canonical::CanonicalHttpClient, sdk};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const CAPS: &str = r#"{"audio":["g.711-mu"]}"#;

fn options() -> sdk::RequestOptions {
    sdk::RequestOptions::new(Duration::from_secs(5)).unwrap()
}

fn mutation(id: &str) -> sdk::MutationOptions {
    sdk::MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}

fn bearer_config(
    f: &Fixture,
    credential: &str,
) -> connect_client::application::ApplicationClientConfig {
    let mut config = canonical_http_config(f);
    config.credential = credential.into();
    config
}

async fn bearer(f: &Fixture, credential: &str) -> CanonicalHttpClient {
    CanonicalHttpClient::open(bearer_config(f, credential))
        .await
        .unwrap()
}

/// The committed operation record as the given credential reads it.
async fn record(f: &Fixture, credential: &str, cid: &str, id: &str) -> Value {
    let reply = bearer(f, credential)
        .await
        .operation_get(
            id,
            CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    serde_json::to_value(reply).unwrap()
}

async fn entries(f: &Fixture, cid: &str) -> Vec<Value> {
    let page = bearer(f, &f.client.credential)
        .await
        .conversation_snapshot(cid, serde_json::from_value(json!({"limit":100})).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more);
    page.items
        .into_iter()
        .map(|item| serde_json::to_value(item).unwrap())
        .collect()
}

async fn cursor(f: &Fixture, cid: &str) -> String {
    bearer(f, &f.client.credential)
        .await
        .conversation_snapshot(cid, serde_json::from_value(json!({"limit":100})).unwrap())
        .await
        .unwrap()
        .cursor
}

async fn facts_after(f: &Fixture, cid: &str, after: &str) -> usize {
    let batch = bearer(f, &f.client.credential)
        .await
        .subscribe_conversation(
            cid,
            serde_json::from_value(json!({"after": after, "live": false, "limit": 64})).unwrap(),
        )
        .await
        .unwrap();
    batch
        .frames
        .iter()
        .filter(|frame| frame.kind() == "conversation.event")
        .count()
}

async fn revoke(f: &Fixture, credential: &str) {
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let id = store.authenticate(credential).unwrap().credential_id;
    tokio::task::spawn_blocking(move || store.revoke(&admin, &id))
        .await
        .unwrap()
        .unwrap();
    assert!(f.server.store.authenticate(credential).is_err());
}

fn find_record_id(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => map
            .get("record_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| map.values().find_map(find_record_id)),
        Value::Array(items) => items.iter().find_map(find_record_id),
        _ => None,
    }
}

/// `Authentication` -> `authentication`, `ReadOnly` -> `read-only`: the
/// spelling the Node, Python and browser SDKs report.
fn kebab(debug: String) -> String {
    let mut out = String::new();
    for (i, c) in debug.chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            out.push('-');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

fn kind_name(kind: sdk::ErrorKind) -> String {
    kebab(format!("{kind:?}"))
}

fn certainty_name(certainty: sdk::Certainty) -> String {
    kebab(format!("{certainty:?}"))
}

fn rust_failure(error: &sdk::Error) -> Value {
    json!({"kind": kind_name(error.kind), "certainty": certainty_name(error.certainty),
           "observation": error.observation.is_some(), "answered": error.problem.is_some()})
}

/// Read until this client itself reports that its authority ended. Until then
/// the server still answers, so the connection is alive; afterwards the client
/// sends nothing, so every later call is known to be unsent.
async fn rust_end(view: &sdk::Conversation) -> Value {
    let mut reads = Vec::new();
    loop {
        let read = match view
            .history(
                sdk::MessageHistoryQuery {
                    limit: Some(1),
                    ..Default::default()
                },
                options(),
            )
            .await
        {
            Ok(_) => json!({"accepted": true}),
            Err(error) => rust_failure(&error),
        };
        let answered = read["answered"] == true;
        reads.push(read);
        if !answered || reads.len() == MAXIMUM_READS {
            return json!(reads);
        }
    }
}

async fn rust_outcome<T>(reply: sdk::Result<sdk::Operation<T>>) -> Value {
    match reply {
        Err(error) => rust_failure(&error),
        Ok(pending) => match pending.wait(options()).await {
            Err(error) => rust_failure(&error),
            Ok(_) => json!({"accepted": true}),
        },
    }
}

/// Far more reads than fit between a revocation and its notice.
const MAXIMUM_READS: usize = 10_000;

struct Target {
    name: &'static str,
    cid: String,
    message: String,
    target: String,
    solo: String,
    owner: CanonicalClientConfig,
    peer: CanonicalClientConfig,
    read_at: String,
}

/// The Rust SDK runs the same phases in process.
struct RustProbe {
    owner: sdk::Client,
    peer: sdk::Client,
    saved: Option<(Value, Value)>,
}

impl RustProbe {
    async fn start(t: &Target) -> Self {
        let tenant: sdk::TenantId = "tnt_default".parse().unwrap();
        Self {
            owner: sdk::Client::connect(t.owner.clone(), tenant.clone())
                .await
                .unwrap(),
            peer: sdk::Client::connect(t.peer.clone(), tenant).await.unwrap(),
            saved: None,
        }
    }
    async fn phase(&mut self, t: &Target, name: &str) -> Value {
        let tag = t.name;
        let cid: sdk::ConversationId = t.cid.parse().unwrap();
        let caps: Value = serde_json::from_str(CAPS).unwrap();
        let close = || sdk::ConversationCloseOptions {
            reason: Some("revocation".into()),
            reason_code: Some(200),
            expected_revision: None,
        };
        let query = || sdk::MessageHistoryQuery {
            limit: Some(1),
            ..Default::default()
        };
        let room = self.owner.conversation_by_id(cid.clone());
        let view = self.peer.conversation_by_id(cid.clone());
        match name {
            "solo" => {
                let invite = |id: String| {
                    room.invite(
                        t.solo.parse().unwrap(),
                        vec![],
                        sdk::SessionMedium::Voice,
                        "conference".into(),
                        caps.clone(),
                        mutation(&id),
                    )
                };
                let first = invite(format!("{tag}-solo"))
                    .await
                    .unwrap()
                    .wait(options())
                    .await
                    .unwrap();
                let session = first.value.refresh(options()).await.unwrap();
                let issuer = room
                    .refresh(options())
                    .await
                    .unwrap()
                    .participants
                    .into_iter()
                    .find(|p| p.identity_id.as_str() == t.owner.identity_id && p.active)
                    .unwrap();
                let replay = invite(format!("{tag}-solo"))
                    .await
                    .unwrap()
                    .wait(options())
                    .await
                    .unwrap();
                let reopen = rust_outcome(invite(format!("{tag}-solo-again")).await).await;
                json!({"phase":"solo","record_id":first.snapshot.record_id,"state":session.state,
                    "topology_revision":session.topology_revision.get(),"session_revision":session.revision.get(),
                    "issuer_participant":issuer.id,"issuer_epoch":issuer.membership_epoch,
                    "replay_record_id":replay.snapshot.record_id,"reopen":reopen})
            }
            "allowed" => {
                let page = view.history(query(), options()).await.unwrap();
                let read = view
                    .report_read(
                        t.message.parse().unwrap(),
                        t.read_at.clone(),
                        mutation(&format!("{tag}-read")),
                    )
                    .await
                    .unwrap();
                let read_saved = read.reference_json();
                let read_done = read.wait(options()).await.unwrap();
                let closing = room
                    .close(close(), mutation(&format!("{tag}-close")))
                    .await
                    .unwrap();
                let close_saved = closing.reference_json();
                let close_done = closing.wait(options()).await.unwrap();
                self.saved = Some((read_saved, close_saved));
                json!({"phase":"allowed","history":page.messages.iter().map(|m| m.message_id.as_str()).collect::<Vec<_>>(),
                    "read_record":read_done.snapshot.record_id,"read_message":read_done.value.message_id,
                    "read_participant":read_done.value.participant_id,"read_epoch":read_done.value.membership_epoch,
                    "close_record":close_done.snapshot.record_id,"closed_id":close_done.value.id().as_str()})
            }
            "revoked" => {
                let (read_saved, close_saved) = self.saved.clone().unwrap();
                let peer_end = rust_end(&view).await;
                let owner_end = rust_end(&room).await;
                let history = match view.history(query(), options()).await {
                    Ok(_) => json!({"accepted": true}),
                    Err(error) => rust_failure(&error),
                };
                let read_replay = rust_outcome(
                    view.report_read(
                        t.message.parse().unwrap(),
                        t.read_at.clone(),
                        mutation(&format!("{tag}-read")),
                    )
                    .await,
                )
                .await;
                let close_replay =
                    rust_outcome(room.close(close(), mutation(&format!("{tag}-close"))).await)
                        .await;
                let status = |client: &sdk::Client, saved: Value, read: bool| {
                    let client = client.clone();
                    async move {
                        let result = if read {
                            client
                                .restore(saved, client.operation_kinds().message_read)
                                .unwrap()
                                .status(options())
                                .await
                        } else {
                            client
                                .restore(saved, client.operation_kinds().conversation_close)
                                .unwrap()
                                .status(options())
                                .await
                        };
                        match result {
                            Ok(_) => json!({"accepted": true}),
                            Err(error) => rust_failure(&error),
                        }
                    }
                };
                let read_restore = status(&self.peer, read_saved, true).await;
                let close_restore = status(&self.owner, close_saved, false).await;
                // A replay normally arrives on a new connection.
                let tenant: sdk::TenantId = "tnt_default".parse().unwrap();
                let fresh = match (
                    sdk::Client::connect(t.peer.clone(), tenant.clone()).await,
                    sdk::Client::connect(t.owner.clone(), tenant).await,
                ) {
                    (Ok(peer2), Ok(owner2)) => {
                        let view2 = peer2.conversation_by_id(cid.clone());
                        let room2 = owner2.conversation_by_id(cid.clone());
                        let history = match view2.history(query(), options()).await {
                            Ok(_) => json!({"accepted": true}),
                            Err(error) => rust_failure(&error),
                        };
                        let read_replay = rust_outcome(
                            view2
                                .report_read(
                                    t.message.parse().unwrap(),
                                    t.read_at.clone(),
                                    mutation(&format!("{tag}-read")),
                                )
                                .await,
                        )
                        .await;
                        let close_replay = rust_outcome(
                            room2
                                .close(close(), mutation(&format!("{tag}-close")))
                                .await,
                        )
                        .await;
                        let _ = peer2.close(options()).await;
                        let _ = owner2.close(options()).await;
                        json!({"history":history,"read_replay":read_replay,"close_replay":close_replay})
                    }
                    (peer2, owner2) => {
                        let connect = |r: &sdk::Result<sdk::Client>| match r {
                            Ok(_) => json!({"accepted": true}),
                            Err(error) => rust_failure(error),
                        };
                        json!({"connect_peer": connect(&peer2), "connect_owner": connect(&owner2)})
                    }
                };
                json!({"phase":"revoked","peer_end":peer_end,"owner_end":owner_end,"refusals":{"history":history,"read_replay":read_replay,
                    "close_replay":close_replay,"read_restore":read_restore,"close_restore":close_restore},
                    "fresh": fresh})
            }
            _ => unreachable!(),
        }
    }
    async fn finish(self) {
        let _ = self.peer.close(options()).await;
        let _ = self.owner.close(options()).await;
    }
}

/// One language SDK process, driven phase by phase over stdin/stdout.
struct Process {
    child: tokio::process::Child,
    lines: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    stdin: tokio::process::ChildStdin,
}

impl Process {
    fn start(f: &Fixture, t: &Target, root: &Path, evidence: &Path) -> Self {
        let write_config = |name: &str, control: &CanonicalClientConfig| {
            let path = f.temp.path().join(format!("{}-{name}.toml", t.name));
            let config = sdk::ClientConfig {
                control: control.clone(),
                tenant_id: "tnt_default".parse().unwrap(),
                native_video_feedback: false,
                application: None,
            };
            init::private_write(&path, toml::to_string(&config).unwrap().as_bytes()).unwrap();
            path
        };
        let spec = f.temp.path().join(format!("{}-spec.json", t.name));
        init::private_write(
            &spec,
            &serde_json::to_vec(&json!({
                "tag": t.name, "cid": t.cid, "message_id": t.message, "read_at": t.read_at,
                "solo_session": t.solo, "owner_identity": t.owner.identity_id,
                "owner_config": write_config("owner", &t.owner), "peer_config": write_config("peer", &t.peer),
                "executable": env!("CARGO_BIN_EXE_connect"),
            }))
            .unwrap(),
        )
        .unwrap();
        let mut command = match t.name {
            "node" => {
                let mut c = tokio::process::Command::new(
                    std::env::var_os("CONNECT_GATE6_NODE").unwrap_or_else(|| "node".into()),
                );
                c.arg(root.join("sdk/tests/revision6_server_probe.mjs"));
                c
            }
            "python" => {
                let mut c = tokio::process::Command::new(
                    std::env::var_os("CONNECT_GATE6_PYTHON").unwrap_or_else(|| "python3".into()),
                );
                c.arg(root.join("sdk/tests/revision6_server_probe.py"))
                    .env("PYTHONPATH", root.join("sdk/python"))
                    .env("PYTHONDONTWRITEBYTECODE", "1");
                c
            }
            _ => unreachable!(),
        };
        let stderr = std::fs::File::create(evidence.join(format!("{}.stderr", t.name))).unwrap();
        let mut child = command
            .arg(&spec)
            .current_dir(root.join("sdk/tests"))
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr))
            .spawn()
            .unwrap();
        Self {
            lines: BufReader::new(child.stdout.take().unwrap()).lines(),
            stdin: child.stdin.take().unwrap(),
            child,
        }
    }
    async fn phase(&mut self, name: &str) -> Value {
        self.stdin
            .write_all(format!("{name}\n").as_bytes())
            .await
            .unwrap();
        self.stdin.flush().await.unwrap();
        let line = tokio::time::timeout(Duration::from_secs(60), self.lines.next_line())
            .await
            .expect("SDK phase is bounded")
            .unwrap()
            .expect("SDK phase result");
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["phase"], name, "{value}");
        value
    }
    async fn finish(mut self) {
        drop(self.stdin);
        let status = tokio::time::timeout(Duration::from_secs(30), self.child.wait())
            .await
            .expect("SDK process exit is bounded")
            .unwrap();
        assert!(status.success());
    }
}

enum Probe {
    Rust(RustProbe),
    Process(Process),
}

impl Probe {
    async fn phase(&mut self, t: &Target, name: &str) -> Value {
        match self {
            Self::Rust(p) => p.phase(t, name).await,
            Self::Process(p) => p.phase(name).await,
        }
    }
    async fn finish(self) {
        match self {
            Self::Rust(p) => p.finish().await,
            Self::Process(p) => p.finish().await,
        }
    }
}

/// No outcome may accept a replay or disclose the original.
fn safe(value: &Value, call: &str) {
    assert!(value["kind"].is_string(), "{call}: {value}");
    assert_ne!(value["accepted"], true, "{call}: {value}");
    assert_ne!(value["observation"], true, "{call} disclosed the original");
}

/// The one answer for a read, and for a call never sent, on the retired peer.
fn refused(value: &Value) -> bool {
    value["kind"] == "authentication" && value["certainty"] == "refused"
}

/// Definite, never uncertain, for a fresh connection: refused after submission,
/// or refused while it opens (not-submitted / read-only).
fn definite(value: &Value) -> bool {
    value["kind"] == "authentication"
        && ["refused", "not-submitted", "read-only"]
            .contains(&value["certainty"].as_str().unwrap_or_default())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Explicit Node and Python SDK processes; set CONNECT_REVISION6_EVIDENCE under .local"]
async fn revision_6_methods_and_solo_admission_agree_across_rust_node_and_python_sdks() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let evidence = std::path::PathBuf::from(
        std::env::var_os("CONNECT_REVISION6_EVIDENCE").expect("evidence directory under .local"),
    );
    std::fs::create_dir_all(&evidence).unwrap();
    crate::warm_connect_helper().await;
    let f = Fixture::with_extra_scopes(
        "EdDSA",
        16,
        true,
        false,
        false,
        &["operation.cancel", "operation.reconcile"],
    )
    .await;
    crate::canonical_native_connections::ready_endpoint_with_capabilities(&f, vec!["audio".into()])
        .await;
    let owner = sdk::Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let mut report = serde_json::Map::new();
    let mut indefinite = Vec::new();
    for (index, name) in ["rust", "node", "python"].into_iter().enumerate() {
        let mut rights = Scope::collaboration(vec!["*".into()]);
        rights.operations.push("message_receipt".into());
        let peer = crate::canonical_native_connections::party_with_scope(
            &f,
            &f.peer.identity_id,
            300 + 2 * index,
            vec!["audio".into()],
            rights,
        );
        let issuer = crate::canonical_native_connections::party_with_scope(
            &f,
            &f.client.identity_id,
            301 + 2 * index,
            vec!["audio".into()],
            Scope::collaboration(vec!["*".into()]),
        );
        let room = owner
            .create_conversation(
                vec![f.peer.identity_id.parse().unwrap()],
                sdk::ConversationPolicy::Persistent,
                mutation(&format!("{name}-room")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        let target = room
            .refresh(options())
            .await
            .unwrap()
            .participants
            .into_iter()
            .find(|m| m.identity_id.as_str() == f.peer.identity_id)
            .unwrap()
            .id;
        let message = format!("{name}-message");
        room.send(
            message.parse().unwrap(),
            sdk::NonEmpty {
                first: target.clone(),
                rest: vec![],
            },
            format!("revision 6 {name}"),
            mutation(&format!("{name}-send")),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
        let t = Target {
            name,
            cid: room.id().as_str().into(),
            message: message.clone(),
            target: target.as_str().into(),
            solo: format!("{name}-solo"),
            owner: issuer.clone(),
            peer: peer.clone(),
            read_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        };
        let mut probe = match name {
            "rust" => Probe::Rust(RustProbe::start(&t).await),
            _ => Probe::Process(Process::start(&f, &t, &root, &evidence)),
        };

        // ALIGN-018 / RTEST-510 shape: one present issuer, the same grant
        // record and epoch at the SDK and at the server.
        let solo = probe.phase(&t, "solo").await;
        assert_eq!(solo["state"], "accepted", "{name}: {solo}");
        assert_eq!(solo["topology_revision"], 0, "{name}");
        assert_eq!(solo["record_id"], solo["replay_record_id"], "{name}");
        assert_ne!(solo["reopen"]["accepted"], true, "{name}: {solo}");
        let server_solo = record(&f, &issuer.credential, &t.cid, &format!("{name}-solo")).await;
        assert_eq!(
            find_record_id(&server_solo).as_deref(),
            solo["record_id"].as_str(),
            "{name}: SDK and server name the same admission record"
        );
        let items = entries(&f, &t.cid).await;
        let present = items
            .iter()
            .filter(|e| e["kind"] == "session_participant" && e["data"]["session_id"] == t.solo)
            .collect::<Vec<_>>();
        assert_eq!(present.len(), 1, "{name}: {present:?}");
        assert_eq!(present[0]["data"]["state"], "present");
        let issuer_entry = items
            .iter()
            .find(|e| {
                e["kind"] == "participant"
                    && e["data"]["identity_id"] == f.client.identity_id
                    && e["data"]["active"] == true
            })
            .cloned();
        let entry = issuer_entry.as_ref().expect("server issuer entry");
        assert_eq!(
            entry["data"]["membership_epoch"], solo["issuer_epoch"],
            "{name}"
        );
        let grant = &present[0]["data"];
        assert_eq!(grant["membership_epoch"], solo["issuer_epoch"], "{name}");
        assert_eq!(
            grant["participant_id"], solo["issuer_participant"],
            "{name}"
        );
        let target_epoch = items
            .iter()
            .find(|e| e["kind"] == "participant" && e["data"]["participant_id"] == t.target)
            .map(|e| e["data"]["membership_epoch"].clone());

        // ALIGN-013: allowed scope.
        let allowed = probe.phase(&t, "allowed").await;
        assert_eq!(allowed["history"], json!([message]), "{name}: {allowed}");
        assert_eq!(allowed["read_message"], message.as_str());
        assert_eq!(allowed["read_participant"], t.target.as_str());
        assert_eq!(
            Some(&allowed["read_epoch"]),
            target_epoch.as_ref(),
            "{name}: receipt epoch"
        );
        assert_eq!(allowed["closed_id"], t.cid.as_str());
        let read_record = record(&f, &peer.credential, &t.cid, &format!("{name}-read")).await;
        assert_eq!(
            find_record_id(&read_record).as_deref(),
            allowed["read_record"].as_str()
        );
        let close_record = record(&f, &issuer.credential, &t.cid, &format!("{name}-close")).await;
        assert_eq!(
            find_record_id(&close_record).as_deref(),
            allowed["close_record"].as_str()
        );

        // ALIGN-013: revoked credentials.
        let after = cursor(&f, &t.cid).await;
        revoke(&f, &peer.credential).await;
        revoke(&f, &issuer.credential).await;
        let revoked = probe.phase(&t, "revoked").await;
        for side in ["peer_end", "owner_end"] {
            let reads = revoked[side].as_array().expect("reads until the end");
            for value in reads {
                safe(value, &format!("{name} {side}"));
                // A read changes nothing: sent or not, it is refused.
                if !refused(value) {
                    indefinite.push(format!("{name} {side}: {value}"));
                }
            }
            assert_eq!(
                reads.last().unwrap()["answered"],
                false,
                "{name} {side}: the client never reported its own end"
            );
        }
        // Both clients know their authority ended, so none of these was sent.
        for call in [
            "history",
            "read_replay",
            "close_replay",
            "read_restore",
            "close_restore",
        ] {
            let value = &revoked["refusals"][call];
            safe(value, &format!("{name} open {call}"));
            if !refused(value) || value["answered"] != false {
                indefinite.push(format!("{name} {call}: {value}"));
            }
        }
        let fresh = revoked["fresh"].as_object().unwrap();
        assert!(!fresh.is_empty(), "{name}");
        for (call, value) in fresh {
            safe(value, &format!("{name} fresh {call}"));
            assert!(definite(value), "{name} fresh {call}: {value}");
        }
        assert_eq!(facts_after(&f, &t.cid, &after).await, 0, "{name}");
        probe.finish().await;
        let current = crate::canonical_native_connections::party_with_scope(
            &f,
            &f.client.identity_id,
            320 + index,
            vec!["audio".into()],
            Scope::collaboration(vec!["*".into()]),
        );
        let unchanged = record(&f, &current.credential, &t.cid, &format!("{name}-close")).await;
        assert_eq!(
            find_record_id(&unchanged).as_deref(),
            allowed["close_record"].as_str(),
            "{name}: current authority reads the same close record"
        );
        let row = json!({"solo": solo, "server_solo_record": find_record_id(&server_solo),
            "server_session_participant": present[0], "server_issuer": issuer_entry,
            "server_target_epoch": target_epoch, "allowed": allowed, "revoked": revoked});
        std::fs::write(
            evidence.join(format!("{name}.json")),
            serde_json::to_vec_pretty(&row).unwrap(),
        )
        .unwrap();
        report.insert(name.into(), row);
    }
    std::fs::write(
        evidence.join("summary.json"),
        serde_json::to_vec_pretty(&Value::Object(report)).unwrap(),
    )
    .unwrap();
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
    // Last, so that a failure here still leaves evidence for every target.
    assert!(
        indefinite.is_empty(),
        "the connection open at revocation gave no definite refusal: {indefinite:#?}"
    );
}
