//! A killed server process with ordinary WebRTC offers in progress. These are
//! the offers that live only on the Session journal.
use super::*;
use tokio::io::{AsyncBufReadExt, BufReader};

const OWED: usize = 4;

/// `connect serve` on the fixture's own installation, ready for clients.
async fn serve(temp: &Path, config: &CanonicalServerConfig) -> tokio::process::Child {
    let mut child = spawn(temp, config);
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.starts_with("websocket=") {
                return true;
            }
        }
        false
    })
    .await;
    if !matches!(ready, Ok(true)) {
        let _ = child.kill().await;
        panic!("server process is not ready ({ready:?}): {}", errors(temp));
    }
    // Keep draining, so the process can never block on this pipe.
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    child
}
fn spawn(temp: &Path, config: &CanonicalServerConfig) -> tokio::process::Child {
    let path = temp.join("killed-server.toml");
    std::fs::write(&path, toml::to_string(config).unwrap()).unwrap();
    tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args(["serve", "--config"])
        .arg(&path)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::fs::File::create(temp.join("killed-server.log")).unwrap())
        .spawn()
        .unwrap()
}
fn errors(temp: &Path) -> String {
    std::fs::read_to_string(temp.join("killed-server.log")).unwrap_or_default()
}
fn opus() -> WebRtcConfig {
    let mut config = WebRtcConfig::loopback();
    config.capabilities.audio_codecs = vec![CodecInfo::from_name_with_defaults("opus")];
    config
}
fn free() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}
fn numbered(cid: &str, sdp: &str, index: usize) -> Value {
    let mut value = offer(cid, sdp);
    value["payload"]["capabilities"]["audio_codecs"] =
        json!([{"name":"opus","params":{"sample_rate":48000,"channels":1}}]);
    value["payload"]["streams_offered"][0]["codec_preferences"] = json!(["opus"]);
    value["connid"] = json!(format!("killed-connection-{index}"));
    value["operation_id"] = json!(format!("killed-offer-{index}"));
    value
}
fn record(f: &Fixture, operation: String) -> connect_protocol::transitions::OperationRecord {
    let store = &f.server.store;
    let key = store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    store
        .execute_operation_action(
            &key,
            OperationAction::Get {
                operation_id: operation,
            },
        )
        .unwrap()
}

/// The process is killed with SIGKILL, so no shutdown or drop settles
/// anything, and its successor is killed between two recovery commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_server_settles_its_webrtc_offers_once_across_two_kills() {
    let mut f = configured("EdDSA", 16, None).await;
    provision(&f).await;
    let cid = solo_with(&f, "opus").await;
    let mut config = f.config.clone();
    config.bind = f.server.address;
    let websocket = free();
    config.websocket.as_mut().unwrap().bind = websocket;
    config.webrtc = Some(connect_server::canonical_webrtc::CanonicalWebRtcConfig {
        profile: connect_server::canonical_webrtc::CanonicalWebRtcProfile::Opus,
        max_peers: OWED + 1,
        addressing: None,
    });
    f.server.shutdown().await.unwrap();

    let mut child = serve(f.temp.path(), &config).await;
    let mut open = Vec::new();
    for index in 0..OWED {
        let caller = RvoipPeerConnection::new(&opus(), PeerRole::Offerer)
            .await
            .unwrap();
        let sdp = caller.create_offer_and_gather().await.unwrap();
        let mut ws = Peer::open_at(websocket, &f.client).await;
        ws.send(numbered(&cid, &sdp, index), true).await;
        let answer = ws.read().await;
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{index}: {:?}",
            answer.original()
        );
        open.push((caller, ws, sdp));
    }
    child.kill().await.unwrap();

    // The journal is only read here, and locked so that it cannot advance.
    let journal = rusqlite::Connection::open(&config.database).unwrap();
    journal.busy_timeout(Duration::ZERO).unwrap();
    let commands = || -> usize {
        journal
            .query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=41",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let crashed = commands();
    assert!(
        crashed >= OWED,
        "the offers are journaled commands: {crashed}"
    );
    let mut child = spawn(f.temp.path(), &config);
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while commands() == crashed {
        if child.try_wait().unwrap().is_some() {
            panic!("the successor refused to open: {}", errors(f.temp.path()));
        }
        assert!(std::time::Instant::now() < deadline, "nothing was settled");
    }
    while journal.execute_batch("BEGIN IMMEDIATE").is_err() {
        assert!(std::time::Instant::now() < deadline, "no turn");
    }
    let settled = commands() - crashed;
    child.kill().await.unwrap();
    journal.execute_batch("ROLLBACK").unwrap();
    println!("second kill after {settled} of {OWED} settlements");
    assert!(
        (1..OWED).contains(&settled),
        "the second kill must land inside recovery: {settled} of {OWED}"
    );

    f.server = RunningCanonicalServer::start(config)
        .await
        .expect("the successor must open the killed server's state");
    for index in 0..OWED {
        let record = record(&f, format!("killed-offer-{index}"));
        assert_eq!(record.state, OperationState::Failed, "{record:?}");
        assert_eq!(record.effects.len(), 1, "never dispatched again");
        assert_eq!(
            record.problem.as_ref().map(|problem| &problem["code"]),
            Some(&json!("interrupted"))
        );
    }
    assert_eq!(
        commands(),
        crashed + OWED,
        "each offer is settled exactly once"
    );
    drop(journal);

    // The old ID reports its outcome and the room still takes a new offer.
    let (caller, _, sdp) = &open[0];
    let mut ws = Peer::open(&f).await;
    let replay = ws.send(numbered(&cid, sdp, 0), true).await;
    let update = ws.read().await;
    assert_eq!(
        update.kind(),
        "operation.updated",
        "{:?}",
        update.original()
    );
    assert_eq!(update.original()["in_reply_to"], replay);
    assert_eq!(update.original()["payload"]["state"], "failed");
    assert_eq!(ws.read().await.kind(), "ack");
    let sdp = caller.create_offer_and_gather().await.unwrap();
    ws.send(numbered(&cid, &sdp, OWED), true).await;
    let answer = ws.read().await;
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    drop(ws);
    for (caller, ws, _) in open {
        drop(ws);
        caller.close().await.unwrap();
    }
    f.server.shutdown().await.unwrap();
}
