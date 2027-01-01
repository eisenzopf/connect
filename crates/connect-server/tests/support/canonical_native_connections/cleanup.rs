//! Blocking authority custody cannot stall the async transport executor.
use super::*;

/// What a participant is told about one connection of the conversation: the
/// state in the conversation's own answer over HTTP. `None` when the answer
/// does not list the connection.
async fn told_state(
    endpoint: std::net::SocketAddr,
    credential: &str,
    cid: &str,
    connection: &str,
) -> std::result::Result<Option<String>, String> {
    let config = connect_client::application::ApplicationClientConfig {
        endpoint,
        credential: credential.into(),
        expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
        timeout_ms: 10_000,
    };
    let mut http = CanonicalHttpClient::open(config)
        .await
        .map_err(|e| format!("{e:?}"))?;
    let page = http
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .map_err(|e| format!("{e:?}"))?;
    let page = serde_json::to_value(page).unwrap();
    assert_eq!(page["has_more"], false, "the answer has a further page");
    Ok(page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "connection" && item["data"]["connection_id"] == connection)
        .map(|item| item["data"]["state"].as_str().unwrap().to_owned()))
}

/// Another writer holds the database, so nothing is saved until the release.
/// It lets go by itself after half a minute, so a failed test cannot hang.
pub(super) struct HeldDatabase {
    release: std::sync::mpsc::Sender<()>,
    writer: std::thread::JoinHandle<bool>,
}

impl HeldDatabase {
    pub(super) async fn hold(database: std::path::PathBuf) -> Self {
        let (entered, held) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let mut connection = rusqlite::Connection::open(database).unwrap();
            let transaction = connection
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            entered.send(()).unwrap();
            let released_by_test = released.recv_timeout(Duration::from_secs(30)).is_ok();
            transaction.rollback().unwrap();
            released_by_test
        });
        held.await.unwrap();
        Self { release, writer }
    }

    /// True when the test let go before the watchdog did.
    fn release(self) -> bool {
        let sent = self.release.send(()).is_ok();
        self.writer.join().unwrap() && sent
    }
}

/// The journal's own entries that say this connection retired, read from the
/// file while no server runs. Only for the question of who saved them: what
/// people are told is read with `told_state`.
pub(super) fn saved_retirements(database: &std::path::Path, connection: &str) -> usize {
    use rusqlite::types::ValueRef;
    let db = rusqlite::Connection::open(database).unwrap();
    let mut facts = db.prepare("SELECT * FROM durable_journal_facts").unwrap();
    let columns = facts.column_count();
    let named = format!(r#"\"connection_id\":\"{connection}\""#);
    let mut rows = facts.query([]).unwrap();
    let mut found = 0;
    while let Some(row) = rows.next().unwrap() {
        let retired = (0..columns).any(|column| match row.get_ref(column).unwrap() {
            ValueRef::Text(bytes) | ValueRef::Blob(bytes) => {
                let text = String::from_utf8_lossy(bytes);
                text.contains(r#""kind":"connection_retired""#) && text.contains(&named)
            }
            _ => false,
        });
        found += usize::from(retired);
    }
    found
}

fn in_use(state: &std::result::Result<Option<String>, String>) -> bool {
    matches!(
        state.as_ref().map(|s| s.as_deref()),
        Ok(Some("ready" | "active"))
    )
}

fn retired(state: &std::result::Result<Option<String>, String>) -> bool {
    matches!(state.as_ref().map(|s| s.as_deref()), Ok(Some("retired")))
}

#[tokio::test]
async fn production_native_cleanup_wait_keeps_unrelated_signed_commands_running_and_retains_unsettled_custody(
) {
    let mut scene = codecs::setup().await;
    let identity = scene.f.server.durable_identity("cleanup-probe").await.id;
    let config = party_with_capabilities(&scene.f, &identity, 108, false, vec!["audio".into()]);
    let mut probe = CanonicalClient::open(config).await.unwrap();
    let http = scene.f.server.http_address.unwrap();
    let state = || told_state(http, &scene.f.client.credential, &scene.cid, "codec-target");
    let before = state().await;
    assert!(in_use(&before), "{before:?}");
    let hold = HeldDatabase::hold(scene.f.config.database.clone()).await;
    let started = tokio::time::Instant::now();
    scene.clients[1].close();
    // Native cleanup has to save that the connection retired. This
    // independent writer deliberately keeps that save waiting.
    // Repeated real commands span the native worker's100ms retirement probe.
    for _ in 0..4 {
        let id = probe.keepalive().await.unwrap();
        reply(&mut probe, &id, "ack").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "blocking cleanup starved unrelated reliable commands"
    );
    // The device is gone and the save waits: the answer may leave the
    // connection out, but it cannot say that the connection retired.
    let pending = state().await;
    eprintln!("told while the save waits: {pending:?}");
    assert!(
        pending.is_ok() && !retired(&pending),
        "blocked metadata cleanup claimed completion: {pending:?}"
    );
    assert!(
        hold.release(),
        "database watchdog elapsed before the reading"
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if retired(&state().await) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "actual retired route did not settle after writer release"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_slots(&scene.f, 1).await;
    let id = scene.clients[0].keepalive().await.unwrap();
    reply(&mut scene.clients[0], &id, "ack").await;
    let id = probe.keepalive().await.unwrap();
    reply(&mut probe, &id, "ack").await;
    for client in scene.clients {
        client.shutdown().await.unwrap();
    }
    probe.shutdown().await.unwrap();
    scene.f.server.shutdown().await.unwrap();
}

/// A blocked terminal write on the real database must leave another admitted
/// route on the same server delivering decodable audio.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_native_retirement_persistence_preserves_neighboring_decoded_audio() {
    let mut scene = codecs::setup().await;
    let config = party_with_capabilities(
        &scene.f,
        &scene.f.peer.identity_id,
        109,
        false,
        vec!["audio".into()],
    );
    let token = config.credential.clone();
    let mut retiring = CanonicalClient::open(config).await.unwrap();
    negotiate_media(
        &mut retiring, &scene.cid, "side-offer", "side-connection",
        json!([{"id":"side-monitor","kind":"audio","direction":"recvonly","codec_preferences":["g.711-mu"]}]),
        av_capabilities(),
    ).await;
    wait_native_operation(&scene.f, &token, &scene.cid, "side-offer").await;
    wait_native_owners(&scene.f, 3).await;

    use futures_util::FutureExt;
    let database = scene.f.config.database.clone();
    let (entered, held) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let mut connection = rusqlite::Connection::open(database).unwrap();
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        entered.send(()).unwrap();
        let released_by_test = released.recv_timeout(Duration::from_secs(8)).is_ok();
        transaction.rollback().unwrap();
        released_by_test
    });
    held.await.unwrap();
    let http = scene.f.server.http_address.unwrap();
    let credential = scene.f.client.credential.clone();
    let cid = scene.cid.clone();
    let told = |connection: &'static str| told_state(http, &credential, &cid, connection);
    let admitted = told("side-connection").await;
    assert!(in_use(&admitted), "{admitted:?}");
    let observed = std::panic::AssertUnwindSafe(async {
        retiring.close();
        // Observe the actual physical disconnect before submitting any marked
        // audio. The independent SQLite writer still excludes terminal persistence.
        wait_native_owners(&scene.f, 2).await;
        let before = told("side-connection").await;
        eprintln!("told while the database is held: {before:?}");
        assert!(before.is_ok() && !retired(&before), "{before:?}");
        let (source, target) = scene.clients.split_at_mut(1);
        // Each marker is generated only after physical retirement. Distinct frequencies
        // cannot be satisfied by a delayed copy of the preceding marker or by silence.
        let mut last = None;
        for (first, period) in [(8000, 16), (8024, 8), (8048, 32)] {
            let timestamp = decoded_retirement_marker(
                &source[0],
                &mut target[0],
                scene.sh,
                scene.th,
                first,
                period,
            )
            .await;
            if let Some(last) = last {
                assert!((1..(1 << 31)).contains(&timestamp.wrapping_sub(last)));
            }
            eprintln!("retirement marker decoded period={period} rtp_timestamp={timestamp}");
            last = Some(timestamp);
            assert_eq!(
                told("side-connection").await,
                before,
                "terminal writes escaped SQLite exclusion"
            );
        }
    })
    .catch_unwind()
    .await;
    let released_by_test = release.send(()).is_ok();
    let writer_joined = writer.join().unwrap();
    retiring.shutdown().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !retired(&told("side-connection").await) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "retirement did not settle"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    wait_native_owners(&scene.f, 2).await;
    for client in scene.clients {
        client.shutdown().await.unwrap();
    }
    wait_native_owners(&scene.f, 0).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut settled = 0;
            for connection in ["codec-source", "codec-target", "side-connection"] {
                settled += usize::from(retired(&told(connection).await));
            }
            if settled == 3 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the three original native lifetimes did not persist retirement");
    scene.f.server.shutdown().await.unwrap();
    assert!(
        released_by_test && writer_joined,
        "database watchdog elapsed before media proof"
    );
    if let Err(panic) = observed {
        std::panic::resume_unwind(panic);
    }
}

async fn wait_native_owners(f: &Fixture, expected: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let live = f.server.service.canonical_runtime_snapshot().unwrap();
            let resources = (live.media_readers, live.peer_session_views, live.replacement_preparations);
            if (live.physical_peers, live.connections) == (expected, expected)
                && (expected != 0 || resources == (0, 0, 0))
            {
                eprintln!("native retirement physical_peers={} connections={} media_readers={} peer_session_views={} replacement_preparations={}",
                    live.physical_peers, live.connections, resources.0, resources.1, resources.2);
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected physical peers and connection slots to retire together");
}

#[path = "../canonical_pcmu_marker.rs"]
pub(super) mod pcmu_marker;

async fn decoded_retirement_marker(
    source: &CanonicalClient,
    target: &mut CanonicalClient,
    source_handle: u16,
    target_handle: u16,
    first: u32,
    period: usize,
) -> u32 {
    let send = async {
        for sequence in first..first + 24 {
            source
                .send_native_media_datagram(&pcmu_marker::tone_packet(
                    source_handle,
                    sequence,
                    period,
                ))
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receive = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let bytes = target.receive_native_media_datagram().await.unwrap();
            if pcmu_marker::tone_decoded(&bytes, target_handle, period) {
                return rvoip_uctp::substrate::unpack_rtp_datagram(&bytes)
                    .unwrap()
                    .rtp
                    .timestamp;
            }
        }
    });
    let (_, result) = tokio::join!(send, receive);
    result.expect("neighbor did not receive its new audio marker during retirement")
}

// Actual shutdown must settle original custody or report the failure.
#[tokio::test]
async fn production_native_shutdown_settles_exact_lifetimes_after_a_refused_authority_attempt() {
    shutdown_with_cleanup_contention(true).await;
}

#[tokio::test]
async fn production_native_shutdown_reports_unsettled_custody_instead_of_success() {
    shutdown_with_cleanup_contention(false).await;
}

async fn shutdown_with_cleanup_contention(release_after_first_attempt: bool) {
    let scene = codecs::setup().await;
    let config = scene.f.config.clone();
    let credential = scene.f.client.credential.clone();
    let cid = scene.cid.clone();
    let http = scene.f.server.http_address.unwrap();
    for connection in ["codec-source", "codec-target"] {
        let told = told_state(http, &credential, &cid, connection).await;
        assert!(in_use(&told), "{connection}: {told:?}");
        assert_eq!(saved_retirements(&config.database, connection), 0);
    }
    let hold = HeldDatabase::hold(config.database.clone()).await;
    let started = tokio::time::Instant::now();
    let shutdown = scene.f.server.shutdown();
    let result = if release_after_first_attempt {
        let release = async {
            // The first attempts to save must first be refused. The release
            // then leaves time inside the original runtime drain.
            tokio::time::sleep(Duration::from_millis(2400)).await;
            hold.release()
        };
        let (result, released) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(5), shutdown),
            release
        );
        assert!(released, "database watchdog elapsed before the release");
        result.unwrap()
    } else {
        let result = tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .unwrap();
        assert!(
            hold.release(),
            "database watchdog elapsed before shutdown returned"
        );
        result
    };
    for client in scene.clients {
        client.shutdown().await.unwrap();
    }
    eprintln!(
        "original native shutdown result={result:?} elapsed_ms={}",
        started.elapsed().as_millis()
    );
    if release_after_first_attempt {
        result.unwrap();
        // No server runs now, so these entries are the shutdown's own.
        let saved = ["codec-source", "codec-target"]
            .map(|connection| saved_retirements(&config.database, connection));
        assert_eq!(
            saved,
            [1, 1],
            "successful shutdown abandoned the original native retirement records"
        );
        // The server that shut down answers nobody, so the next one is asked.
        let successor = connect_server::canonical::RunningCanonicalServer::start(config)
            .await
            .unwrap();
        let http = successor.http_address.unwrap();
        let mut observed = Vec::new();
        for connection in ["codec-source", "codec-target"] {
            observed.push(told_state(http, &credential, &cid, connection).await);
        }
        successor.shutdown().await.unwrap();
        eprintln!("told after the shutdown: {observed:?}");
        assert!(
            observed.iter().all(retired),
            "successful shutdown abandoned the original native retirement records: {observed:?}"
        );
    } else {
        assert!(
            result.is_err(),
            "shutdown reported success while original native custody was unsettled"
        );
    }
}

#[tokio::test]
async fn production_native_server_drop_releases_custodians_before_successor_metadata_recovery() {
    let scene = codecs::setup().await;
    let original_store = std::sync::Arc::downgrade(&scene.f.server.store);
    let config = scene.f.config.clone();
    let credential = scene.f.client.credential.clone();
    let cid = scene.cid.clone();
    let started = tokio::time::Instant::now();
    // Drop retires installation ownership before any explicit Service drain.
    // A native metadata retry must not retain the retired runtime indefinitely.
    drop(scene.f.server);
    for client in scene.clients {
        client.shutdown().await.unwrap();
    }
    let until = started + Duration::from_secs(5);
    while original_store.strong_count() != 0 && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let remaining = original_store.strong_count();
    eprintln!(
        "dropped native runtime retained_store_handles={remaining} elapsed_ms={}",
        started.elapsed().as_millis()
    );
    assert_eq!(
        remaining, 0,
        "stopped native custodians retained their retired runtime beyond the owner teardown budget"
    );
    let successor = connect_server::canonical::RunningCanonicalServer::start(config)
        .await
        .unwrap();
    let snapshot = successor.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(snapshot.connections, 0);
    assert_eq!(snapshot.physical_peers, 0);
    let http = successor.http_address.unwrap();
    let mut observed = Vec::new();
    for connection in ["codec-source", "codec-target"] {
        observed.push(told_state(http, &credential, &cid, connection).await);
    }
    successor.shutdown().await.unwrap();
    eprintln!("told by the successor: {observed:?}");
    assert!(
        observed.iter().all(retired),
        "exclusive successor did not settle the original absent native lifetimes: {observed:?}"
    );
}

// Byte-identical BEFORE/AFTER witness. It uses only the original public native
// lifecycle and the original server/Store, never a new scope API or shim.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn production_native_packet_observer_wal_handles_retire_while_server_stays_live() {
    fn wal_handles(database: &std::path::Path) -> usize {
        let wal = std::path::PathBuf::from(format!("{}-wal", database.display()));
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| std::fs::read_link(entry.unwrap().path()).ok())
            .filter(|path| path == &wal)
            .count()
    }
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    // Original idle baseline, two observations one second apart; no media,
    // synthetic warmup or direct packet reader is started to fit the baseline.
    let first = wal_handles(&f.config.database);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let baseline = first.max(wal_handles(&f.config.database));
    let (mut scene, ()) =
        codecs::setup_started(f, (), "packet-fd-target", "packet-fd-source").await;
    let (source, target) = scene.clients.split_at_mut(1);
    codecs::decoded_audio(&source[0], &mut target[0], scene.sh, 0, scene.th, 0, 5_000).await;
    let active = wal_handles(&scene.f.config.database);
    let terminal = tokio::time::Instant::now();
    let cutoff = terminal + Duration::from_secs(10);
    let original_clients = scene.clients.len();
    let mut client_joins = Vec::with_capacity(original_clients);
    for client in scene.clients {
        client_joins.push(client.shutdown().await);
    }
    let mut final_count;
    let mut logical_retired;
    loop {
        let runtime = scene.f.server.service.canonical_runtime_snapshot().unwrap();
        logical_retired = runtime.physical_peers == 0 && runtime.connections == 0;
        final_count = wal_handles(&scene.f.config.database);
        if logical_retired && final_count <= baseline || tokio::time::Instant::now() >= cutoff {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let elapsed = terminal.elapsed();
    // Ordinary current control/admin reads still work without a physical peer.
    let administration_current = scene.f.server.store.authenticate(&scene.f.admin).is_ok();
    // Join the original server even in the expected BEFORE failure. The FD
    // verdict is the captured live-server observation, never its shutdown count.
    let server_join = scene.f.server.shutdown().await;
    eprintln!("packet observer original WAL pid={} baseline={baseline} active={active} live_server_final={final_count} retired={logical_retired} elapsed_ms={} clients_original={original_clients} clients_joined={} server_joined={}", std::process::id(), elapsed.as_millis(), client_joins.iter().filter(|r|r.is_ok()).count(), server_join.is_ok());
    assert!(
        client_joins.iter().all(Result::is_ok),
        "original public native client shutdown failed"
    );
    assert!(
        server_join.is_ok(),
        "original public native server shutdown failed: {server_join:?}"
    );
    assert!(
        active > baseline,
        "actual packet workload never exercised WAL readers"
    );
    assert!(
        logical_retired,
        "original public native lifecycle did not retire"
    );
    assert!(
        administration_current,
        "ordinary control authority must remain readable without a packet scope"
    );
    assert!(
        final_count <= baseline,
        "original packet observer WAL handles remained after physical retirement"
    );
    assert!(
        elapsed <= Duration::from_secs(10),
        "original packet observer retirement missed the unchanged ten-second cutoff"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_concurrent_physical_admissions_survive_cold_open_and_reopen() {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    let mut configs = Vec::new();
    for index in 0..4 {
        let identity = f
            .server
            .durable_identity(&format!("packet-open-{index}"))
            .await;
        configs.push(party_with_capabilities(
            &f,
            &identity.id,
            200 + index,
            false,
            vec!["audio".into()],
        ));
    }
    let mut outcomes = Vec::new();
    let mut retired = Vec::new();
    for _round in 0..2 {
        let gate = std::sync::Arc::new(tokio::sync::Barrier::new(configs.len() + 1));
        let mut owners = tokio::task::JoinSet::new();
        for config in configs.iter().cloned() {
            let gate = gate.clone();
            owners.spawn(async move {
                gate.wait().await;
                let Ok(mut client) = CanonicalClient::open(config).await else {
                    return (false, false);
                };
                let admitted = async {
                    let id = client.keepalive().await?;
                    let reply = client.receive_control().await?;
                    Ok::<_, connect_client::ClientError>(
                        reply.kind() == "ack" && reply.original()["in_reply_to"] == id,
                    )
                }
                .await;
                let joined = client.shutdown().await;
                (matches!(admitted, Ok(true)), joined.is_ok())
            });
        }
        let cutoff = tokio::time::Instant::now() + Duration::from_secs(10);
        gate.wait().await;
        while let Some(result) = owners.join_next().await {
            outcomes.push(result.unwrap_or((false, false)));
        }
        let retired_round = loop {
            let current = f.server.service.canonical_runtime_snapshot();
            if current.is_some_and(|v| v.physical_peers == 0) {
                break true;
            }
            if tokio::time::Instant::now() >= cutoff {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        retired.push(retired_round);
    }
    let server_join = f.server.shutdown().await;
    eprintln!("original concurrent physical admissions attempted={} admitted={} clients_joined={} rounds_retired={} server_joined={}", outcomes.len(), outcomes.iter().filter(|v|v.0).count(), outcomes.iter().filter(|v|v.1).count(), retired.iter().filter(|v|**v).count(), server_join.is_ok());
    assert!(
        server_join.is_ok(),
        "original concurrent fixture server did not join"
    );
    assert_eq!(outcomes.len(), 8);
    assert!(
        outcomes.iter().all(|v| v.1),
        "original concurrent fixture clients did not join"
    );
    assert!(
        retired.iter().all(|v| *v),
        "original concurrent physical owners did not retire"
    );
    assert!(
        outcomes.iter().all(|v| v.0),
        "normal concurrent cold physical admission became a permanent refusal"
    );
}
