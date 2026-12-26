//! Invite, be answered, prepare audio: the first thing every application does,
//! through the Rust, Node and Python SDKs against the real canonical server.
//! The server tells the inviting device of each answer on the same stream that
//! carries the replies (U6-REQ-0081, U6-REQ-0187). Each call
//! brings at least three pieces of news (its answer, its end and its record), so
//! there are more here than the 128 frames that one client may keep unread. Evidence for ALIGN-034.
use super::*;
use connect_client::sdk;
use std::path::{Path, PathBuf};

const INVITATIONS: usize = 70;

fn options() -> sdk::RequestOptions {
    sdk::RequestOptions::new(Duration::from_secs(20)).unwrap()
}
fn mutation(id: String) -> sdk::MutationOptions {
    sdk::MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}
fn capabilities() -> Value {
    json!({"audio":["g.711-mu"]})
}

async fn rust(owner: CanonicalClientConfig, peer: CanonicalClientConfig, spec: &Value) -> Value {
    let tenant: sdk::TenantId = "tnt_default".parse().unwrap();
    let owner = sdk::Client::connect(owner, tenant.clone()).await.unwrap();
    let peer = sdk::Client::connect(peer, tenant).await.unwrap();
    let cid: sdk::ConversationId = spec["cid"].as_str().unwrap().parse().unwrap();
    let target: sdk::ParticipantId = spec["peer_participant"].as_str().unwrap().parse().unwrap();
    let session = |client: &sdk::Client, index: usize| {
        client
            .conversation_by_id(cid.clone())
            .session_by_id(format!("rust-session-{index}").parse().unwrap())
    };
    for index in 0..INVITATIONS {
        owner
            .conversation_by_id(cid.clone())
            .invite(
                format!("rust-session-{index}").parse().unwrap(),
                vec![target.clone()],
                sdk::SessionMedium::Voice,
                "conference".into(),
                capabilities(),
                mutation(format!("rust-invite-{index}")),
            )
            .await
            .unwrap_or_else(|error| panic!("invitation {index}: {error:?}"))
            .wait(options())
            .await
            .unwrap_or_else(|error| panic!("invitation {index}: {error:?}"));
        let invited = session(&peer, index);
        let current = invited.refresh(options()).await.unwrap();
        invited
            .accept(
                capabilities(),
                current.topology_revision,
                mutation(format!("rust-accept-{index}")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        if index > 0 {
            // One person may have 32 open Sessions. The first one stays.
            let ending = session(&owner, index);
            let current = ending.refresh(options()).await.unwrap();
            ending
                .end(
                    200,
                    "complete".into(),
                    current.topology_revision,
                    mutation(format!("rust-end-{index}")),
                )
                .await
                .unwrap()
                .wait(options())
                .await
                .unwrap();
        }
    }
    let connection = session(&owner, 0)
        .offer_connection(
            "rust-connection".parse().unwrap(),
            sdk::NonEmpty {
                first: sdk::OfferedStream {
                    id: "rust-audio".parse().unwrap(),
                    kind: sdk::Medium::Audio,
                    direction: sdk::Direction::Sendrecv,
                    codecs: sdk::NonEmpty {
                        first: "g.711-mu".into(),
                        rest: vec![],
                    },
                },
                rest: vec![],
            },
            mutation("rust-audio".into()),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let state = session(&owner, 0).refresh(options()).await.unwrap().state;
    let report = json!({"answered":INVITATIONS,"connection":connection.id().as_str(),
        "stream_revision":connection.receipt_stream_revision().unwrap().get(),"state":state});
    peer.close(options()).await.unwrap();
    owner.close(options()).await.unwrap();
    report
}

async fn process(name: &str, root: &Path, spec: PathBuf) -> Value {
    let (variable, program, script) = match name {
        "node" => (
            "CONNECT_GATE6_NODE",
            "node",
            "answered_invitation_probe.mjs",
        ),
        "python" => (
            "CONNECT_GATE6_PYTHON",
            "python3",
            "answered_invitation_probe.py",
        ),
        _ => unreachable!(),
    };
    let output = tokio::time::timeout(
        Duration::from_secs(180),
        tokio::process::Command::new(std::env::var_os(variable).unwrap_or_else(|| program.into()))
            .arg(root.join("sdk/tests").join(script))
            .arg(spec)
            .env("PYTHONPATH", root.join("sdk/python"))
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .current_dir(root.join("sdk/tests"))
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("the SDK process is bounded")
    .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{name}: {text}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_str(text.trim()).unwrap()
}

async fn answered_then_audio(name: &str) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    crate::warm_connect_helper().await;
    let f = Fixture::with_extra_scopes("EdDSA", 16, true, false, false, &[]).await;
    crate::canonical_native_connections::ready_endpoint_with_capabilities(&f, vec!["audio".into()])
        .await;
    let party = |identity: &str, index| {
        crate::canonical_native_connections::party_with_scope(
            &f,
            identity,
            index,
            vec!["audio".into()],
            Scope::collaboration(vec!["*".into()]),
        )
    };
    let owner = party(&f.client.identity_id, 401);
    let peer = party(&f.peer.identity_id, 402);
    let opener = sdk::Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let room = opener
        .create_conversation(
            vec![f.peer.identity_id.parse().unwrap()],
            sdk::ConversationPolicy::Persistent,
            mutation(format!("{name}-room")),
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
        .find(|member| member.identity_id.as_str() == f.peer.identity_id)
        .unwrap()
        .id;
    let private = |file: &str, bytes: &[u8]| {
        let path = f.temp.path().join(format!("{name}-{file}"));
        init::private_write(&path, bytes).unwrap();
        path
    };
    let config = |role: &str, control: &CanonicalClientConfig| {
        let config = sdk::ClientConfig {
            control: control.clone(),
            tenant_id: "tnt_default".parse().unwrap(),
            native_video_feedback: false,
            application: None,
        };
        private(
            &format!("{role}.toml"),
            toml::to_string(&config).unwrap().as_bytes(),
        )
    };
    let spec = json!({"cid":room.id().as_str(),"peer_participant":target.as_str(),
        "invitations":INVITATIONS,"owner_config":config("owner",&owner),
        "peer_config":config("peer",&peer),"executable":env!("CARGO_BIN_EXE_connect")});
    let report = match name {
        "rust" => rust(owner, peer, &spec).await,
        _ => {
            let path = private("spec.json", &serde_json::to_vec(&spec).unwrap());
            process(name, &root, path).await
        }
    };
    println!("{name}: {report}");
    assert_eq!(report["answered"], INVITATIONS, "{report}");
    assert_eq!(report["connection"], format!("{name}-connection"));
    assert!(report["stream_revision"].as_u64().unwrap() > 0, "{report}");
    assert_eq!(report["state"], "accepted", "{report}");
    opener.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_sdk_prepares_audio_after_its_invitations_are_answered() {
    answered_then_audio("rust").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Explicit Node SDK process; needs a built sdk/typescript/dist"]
async fn node_sdk_prepares_audio_after_its_invitations_are_answered() {
    answered_then_audio("node").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Explicit Python SDK process"]
async fn python_sdk_prepares_audio_after_its_invitations_are_answered() {
    answered_then_audio("python").await;
}
