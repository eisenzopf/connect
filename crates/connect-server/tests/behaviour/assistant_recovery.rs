//! Run the original server in its own process. Keep the loopback provider
//! in the parent so the same counters cover both sides of the restart.
use super::*;
use std::{fs, path::PathBuf};

const ROOT: &str = "CONNECT_ASSISTANT_CRASH_FIXTURE";
const PORT: &str = "CONNECT_ASSISTANT_CRASH_PROVIDER_PORT";
const EXIT_WITH_LIVE_JOB: i32 = 73;

#[derive(serde::Serialize, serde::Deserialize)]
struct Captured {
    config: CanonicalServerConfig,
    client: CanonicalClientConfig,
    peer: ClientConfig,
    admin: String,
    key_revision: u64,
    guest: CanonicalClientConfig,
    conversation: String,
    identity: String,
    participant: String,
    epoch: u64,
    assistant: CanonicalClientConfig,
    acceptance: Request,
    endpoint: String,
    receipt: ContextDelivery,
}

pub(super) struct Restarted {
    pub(super) f: Fixture,
    pub(super) cid: String,
    pub(super) guest_config: CanonicalClientConfig,
    /// The assistant's acceptance, exactly as it was sent before the crash.
    pub(super) acceptance: Request,
}

pub(super) async fn resume_people(
    r: &Restarted,
    assistant: &Assistant,
    observer: &mut CanonicalClient,
    host: &mut CanonicalClient,
    guest: &mut CanonicalClient,
    host_handle: u16,
    guest_handle: u16,
) {
    wait_signed_operation(
        &r.f,
        &r.guest_config,
        &r.cid,
        "guest-offer-2",
        OperationState::Completed,
    )
    .await;
    subscribe(
        host,
        &r.cid,
        "host-conn-2",
        "host-hears-guest-2",
        "guest-voice-2",
    )
    .await;
    subscribe(
        guest,
        &r.cid,
        "guest-conn-2",
        "guest-hears-host-2",
        "host-voice-2",
    )
    .await;
    let audio = async {
        let mut frames = tokio::time::interval(Duration::from_millis(20));
        frames.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        for seq in 60_000u32.. {
            frames.tick().await;
            send_audio_frame(host, host_handle, seq);
            send_audio_frame(guest, guest_handle, seq);
        }
    };
    let departure = async {
        loop {
            let frame = observer.receive().await.unwrap();
            let wire = frame.original();
            if frame.kind() == "session.participant.left"
                && wire["payload"]["participant_id"] == assistant.participant
            {
                assert_eq!(wire["cid"], r.cid);
                assert_eq!(wire["sid"], SESSION);
                assert_eq!(wire["payload"]["reason"], "disconnected");
                return;
            }
        }
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(10), departure) => {
            result.expect("the previous assistant appearance did not close after people resumed");
        },
        _ = audio => panic!("media ended before assistant departure"),
    }
}

async fn exit_with_live_job(root: PathBuf) -> ! {
    let mut r = room(guest_scope(), vec![]).await;
    assert!(r.f.config.database.starts_with(&root));
    let call = establish_call(&mut r).await;
    let mut a = add_assistant(&mut r, assistant_scope()).await;
    let port: u16 = std::env::var(PORT).unwrap().parse().unwrap();
    a.provider.base = format!("http://127.0.0.1:{port}");
    let host = host_assistant(&r.f, &a);
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    let acceptance = accept(&mut r, &a, &mut ai, &host).await;
    assert_eq!(
        settled(&host, &r.cid, &a).await,
        AssistantVapiStatus::ContextReady
    );
    let all = assert_receipts(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        "live delivered receipt",
        |all| public_session(all).iter().any(|d| d.state == "delivered"),
    )
    .await;
    let receipt = public_session(&all)[0];
    let life = receipt.lifecycle.as_ref().unwrap();
    assert!(life.delivery_confirmed && !life.closed && life.cleanup_admitted == Some(false));
    // ContextReady precedes the first media packet. Make this a crash
    // after the exact appearance was committed, so recovery must produce
    // its Left fact before another invitation can target the participant.
    let via = &receipt.destination.as_ref().unwrap().connection_id;
    // The assistant negotiated sendrecv. Its own frames alone cannot prove
    // that both directions flowed. Feed the mix from the guest while the
    // host waits for the exact signed appearance, keeping its read intact.
    let guest_audio = async {
        let mut frames = tokio::time::interval(Duration::from_millis(20));
        frames.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        for seq in 0u32.. {
            frames.tick().await;
            send_audio_frame(&r.guest, call.guest_handle, seq);
        }
    };
    let appearance = async {
        loop {
            let frame = r.host.receive().await.unwrap();
            let wire = frame.original();
            if frame.kind() == "session.participant.joined"
                && wire["payload"]["via_connection"].as_str() == Some(via.as_str())
            {
                assert_eq!(wire["cid"], r.cid);
                assert_eq!(wire["sid"], SESSION);
                assert_eq!(
                    wire["payload"]["participant"]["participant_id"],
                    a.participant
                );
                return;
            }
        }
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(10), appearance) => {
            result.expect("provider delivered context but its physical appearance did not commit");
        },
        _ = guest_audio => panic!("guest media ended before assistant appearance"),
    }
    let captured = Captured {
        config: r.f.config.clone(),
        client: r.f.client.clone(),
        peer: r.f.peer.clone(),
        admin: r.f.admin.clone(),
        key_revision: r.f.key_revision,
        guest: r.guest_config.clone(),
        conversation: r.cid.clone(),
        identity: a.identity.clone(),
        participant: a.participant.clone(),
        epoch: a.epoch,
        assistant: a.config.clone(),
        acceptance,
        endpoint: a.endpoint.clone(),
        receipt: receipt.clone(),
    };
    fs::write(
        root.join("capture.json"),
        serde_json::to_vec(&captured).unwrap(),
    )
    .unwrap();
    // No destructor, host cancellation, end-call, or graceful drain.
    std::process::exit(EXIT_WITH_LIVE_JOB)
}

pub(super) async fn after_crash(test: &str) -> (Restarted, Assistant) {
    if let Some(root) = std::env::var_os(ROOT) {
        exit_with_live_job(root.into()).await;
    }
    let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.local/assistant-recovery");
    fs::create_dir_all(&scratch).unwrap();
    let mut private = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        private.permissions(fs::Permissions::from_mode(0o700));
    }
    let temp = private.tempdir_in(scratch.canonicalize().unwrap()).unwrap();
    let (provider, provider_task) = start_provider().await;
    let port = provider.base.rsplit_once(':').unwrap().1;
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", test, "--nocapture", "--include-ignored"])
        .env(ROOT, temp.path())
        .env(PORT, port)
        .env("TMPDIR", temp.path())
        .env("TMP", temp.path())
        .env("TEMP", temp.path())
        .kill_on_drop(true);
    let exit = tokio::time::timeout(Duration::from_secs(60), child.status())
        .await
        .expect("assistant crash child timed out")
        .unwrap();
    assert_eq!(exit.code(), Some(EXIT_WITH_LIVE_JOB));
    assert_eq!(
        (provider.creates(), provider.exports(), provider.ends()),
        (1, 1, 0)
    );
    let mut captured: Captured =
        serde_json::from_slice(&fs::read(temp.path().join("capture.json")).unwrap()).unwrap();
    fs::remove_file(temp.path().join("capture.json")).unwrap();
    let server = RunningCanonicalServer::start(captured.config.clone())
        .await
        .unwrap();
    captured.client.endpoint = server.address;
    captured.guest.endpoint = server.address;
    captured.assistant.endpoint = server.address;
    let r = Restarted {
        f: Fixture {
            temp,
            server,
            config: captured.config,
            client: captured.client,
            peer: captured.peer,
            admin: captured.admin,
            key_revision: captured.key_revision,
        },
        guest_config: captured.guest,
        acceptance: captured.acceptance,
        cid: captured.conversation,
    };
    let a = Assistant {
        identity: captured.identity,
        participant: captured.participant,
        epoch: captured.epoch,
        config: captured.assistant,
        endpoint: captured.endpoint,
        provider,
        provider_task,
    };
    let all = receipts(&r.f, &r.guest_config.credential, &r.cid).await;
    let old = all
        .iter()
        .find(|d| d.id == captured.receipt.id)
        .expect("receipt survives restart");
    assert_eq!(old.session_id, captured.receipt.session_id);
    assert_eq!(old.destination, captured.receipt.destination);
    assert_eq!(old.provider_ref, captured.receipt.provider_ref);
    assert_eq!(old.watermark, captured.receipt.watermark);
    assert_eq!(
        old.problem,
        Some(connect_protocol::ContextDeliveryProblem::Unknown),
        "{old:?}"
    );
    assert_eq!(old.state, "delivered", "preserve confirmed delivery");
    assert!(
        old.lifecycle.as_ref().is_some_and(|l| l.delivery_confirmed
            && !l.closed
            && l.cleanup_uncertain == Some(true)),
        "{old:?}"
    );
    assert_eq!(
        (
            a.provider.creates(),
            a.provider.exports(),
            a.provider.ends()
        ),
        (1, 1, 0)
    );
    let people = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert!(people.values().all(|s| s == "retired"), "{people:?}");
    (r, a)
}
