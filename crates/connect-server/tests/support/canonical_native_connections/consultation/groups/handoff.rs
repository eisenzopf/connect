//! Actual native handoff from a decoded private audience through public clients.
use super::*;
use connect_protocol::transitions::{OutgoingDisposition, RoleScope};
#[path = "browser_recovery.rs"]
mod browser_recovery;
#[path = "pilot_audio.rs"]
mod pilot_audio;
#[cfg(feature = "test-support")]
#[path = "pilot_updates.rs"]
mod pilot_updates;
use connect_store::native_handoff_pilot_for_test::{mark, PilotRun};

pub(in crate::canonical_native_connections::consultation) fn backup_handoff_state(
    source: &rusqlite::Connection,
    destination: &mut rusqlite::Connection,
    budget: Duration,
) -> anyhow::Result<()> {
    // Failure reporting must not wait indefinitely behind the failed runtime.
    // SQLite's run_to_completion retries Busy/Locked without a deadline.
    source.busy_timeout(Duration::ZERO)?;
    destination.busy_timeout(Duration::ZERO)?;
    let deadline = std::time::Instant::now() + budget;
    let backup = rusqlite::backup::Backup::new(source, destination)?;
    loop {
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "handoff snapshot deadline"
        );
        match backup.step(128)? {
            rusqlite::backup::StepResult::Done => return Ok(()),
            rusqlite::backup::StepResult::More => {}
            rusqlite::backup::StepResult::Busy | rusqlite::backup::StepResult::Locked => {
                std::thread::sleep(Duration::from_millis(1));
            }
            _ => anyhow::bail!("unsupported handoff snapshot result"),
        }
    }
}

fn save_handoff_failure(
    f: &Fixture,
    context: &Value,
    peers: &[Peer],
    source_index: usize,
    allowed: &[usize],
    phase: &str,
) -> anyhow::Result<std::path::PathBuf> {
    let parent =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.local/gate-6/sdk-external");
    std::fs::create_dir_all(&parent)?;
    let directory = parent.join(format!("handoff-failure-{}", uuid::Uuid::new_v4()));
    init::private_directory(&directory)?;
    let database = directory.join("state.sqlite3");
    let source = rusqlite::Connection::open(&f.config.database)?;
    let mut destination = rusqlite::Connection::open(&database)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&database, std::fs::Permissions::from_mode(0o600))?;
    }
    // Metadata survives even when contention prevents a consistent database.
    let connections = peers
        .iter()
        .map(|peer| {
            json!({"id":peer.id,
                "participant":peer.participant,"handle":peer.handle,"live":peer.live,
                "sequence":peer.sequence,"elapsed_milliseconds":peer.clock.elapsed().as_millis()})
        })
        .collect::<Vec<_>>();
    let scope = json!({"case":context,"phase":phase,"source_index":source_index,
        "allowed_receiver_indices":allowed,"connections":connections,
        "captured_at_unix_milliseconds":chrono::Utc::now().timestamp_millis()});
    init::private_write(
        &directory.join("case.json"),
        &serde_json::to_vec_pretty(&scope)?,
    )?;
    let copied = backup_handoff_state(&source, &mut destination, Duration::from_secs(2));
    init::private_write(
        &directory.join("snapshot.json"),
        &serde_json::to_vec_pretty(&json!({"database_complete":copied.is_ok(),
            "error":copied.as_ref().err().map(ToString::to_string)}))?,
    )?;
    // The path identifies metadata/partial state as well as successful backups.
    // A partial SQLite file must never be reported as a consistent snapshot.
    if let Err(error) = copied {
        eprintln!(
            "Handoff failure incomplete private snapshot: {}",
            directory.display()
        );
        return Err(error);
    }
    Ok(directory)
}

async fn handoff_probe(
    f: &Fixture,
    context: &Value,
    peers: &mut [Peer],
    source_index: usize,
    allowed: &[usize],
    phase: &str,
) {
    use futures_util::FutureExt;
    let checked = std::panic::AssertUnwindSafe(super::probe(peers, source_index, allowed, phase))
        .catch_unwind()
        .await;
    if let Err(panic) = checked {
        // Every probe, including private preparation, needs its state before
        // TempDir cleanup. A snapshot failure must not replace the original panic.
        let saved = save_handoff_failure(f, context, peers, source_index, allowed, phase);
        match saved {
            Ok(directory) => eprintln!("Handoff failure private snapshot: {}", directory.display()),
            Err(error) => eprintln!("Handoff failure snapshot unavailable: {error:#}"),
        }
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn handoff_failure_backup_refuses_a_locked_source_within_its_original_budget() {
    let source = rusqlite::Connection::open_in_memory().unwrap();
    source
        .execute_batch("CREATE TABLE witness(value INTEGER); INSERT INTO witness VALUES(1);")
        .unwrap();
    source
        .execute_batch("BEGIN IMMEDIATE; INSERT INTO witness VALUES(2);")
        .unwrap();
    let mut destination = rusqlite::Connection::open_in_memory().unwrap();
    let started = std::time::Instant::now();
    let error =
        backup_handoff_state(&source, &mut destination, Duration::from_millis(25)).unwrap_err();
    assert_eq!(error.to_string(), "handoff snapshot deadline");
    assert!(started.elapsed() < Duration::from_secs(1));
    source.execute_batch("ROLLBACK").unwrap();
    backup_handoff_state(&source, &mut destination, Duration::from_secs(1)).unwrap();
    let values: Vec<i64> = destination
        .prepare("SELECT value FROM witness ORDER BY value")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(values, [1]);
}

#[tokio::test]
async fn handoff_failure_snapshot_preserves_private_consistent_state_and_case_metadata() {
    let f = Fixture::with_native_mcp("EdDSA", 16).await;
    let context = json!({"diagnostic":"capture-self-check","simulated":true});
    let directory = save_handoff_failure(&f, &context, &[], 2, &[1], "capture-self-check").unwrap();
    let case: Value =
        serde_json::from_slice(&std::fs::read(directory.join("case.json")).unwrap()).unwrap();
    assert_eq!(case["case"], context);
    assert_eq!(case["source_index"], 2);
    assert_eq!(case["allowed_receiver_indices"], json!([1]));
    let status: Value =
        serde_json::from_slice(&std::fs::read(directory.join("snapshot.json")).unwrap()).unwrap();
    assert_eq!(status, json!({"database_complete":true,"error":null}));
    let saved = rusqlite::Connection::open(directory.join("state.sqlite3")).unwrap();
    assert_eq!(
        saved
            .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    let source = rusqlite::Connection::open(&f.config.database).unwrap();
    let identities = |c: &rusqlite::Connection| {
        c.query_row("SELECT COUNT(*) FROM identities", [], |r| {
            r.get::<_, u64>(0)
        })
        .unwrap()
    };
    assert!(identities(&saved) > 0);
    assert_eq!(identities(&source), identities(&saved));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
            0o700
        );
        for name in ["state.sqlite3", "case.json", "snapshot.json"] {
            assert_eq!(
                std::fs::metadata(directory.join(name))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }
    eprintln!(
        "Handoff snapshot self-check private state: {}",
        directory.display()
    );
    f.server.shutdown().await.unwrap();
}

fn transfer_traces() -> Value {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/developer/orchestration-readiness/transfer-traces.json"
    )))
    .unwrap()
}

// Keep the HTTP and both signed SDK fixtures on the same reviewed V3
// scenarios as the Session executor. Removing a combination fails the test.
pub(super) fn transfer_cases() -> Vec<(OutgoingDisposition, RoleScope)> {
    let corpus = transfer_traces();
    let cases = corpus["cases"].as_array().unwrap();
    let mut seen = std::collections::BTreeSet::new();
    let mut result = Vec::new();
    for case in cases {
        let disposition: OutgoingDisposition =
            serde_json::from_value(case["outgoing"].clone()).unwrap();
        let scope: RoleScope = serde_json::from_value(case["role_scope"].clone()).unwrap();
        let observe = disposition == OutgoingDisposition::Observe;
        let conversation = scope == RoleScope::Conversation;
        assert!(seen.insert((observe, conversation)));
        assert_eq!(case["observer_receives"], json!(observe));
        assert_eq!(
            case["conversation_revision_delta"],
            json!(u64::from(conversation))
        );
        if observe && !conversation {
            assert_eq!(case["id"], corpus["refusal"]["before"]);
        }
        result.push((disposition, scope));
    }
    assert_eq!(seen.len(), 4);
    result
}

#[tokio::test]
async fn production_native_private_handoff_commits_roles_and_retains_remote_audio() {
    for (disposition, role_scope) in transfer_cases() {
        handoff_case(disposition, role_scope, false).await;
    }
}
#[tokio::test]
async fn production_initial_activation_after_public_handoff_uses_observed_private_flow_without_new_packets(
) {
    handoff_case(OutgoingDisposition::Leave, RoleScope::Session, true).await;
}
async fn handoff_case(
    disposition: OutgoingDisposition,
    role_scope: RoleScope,
    initial_activation: bool,
) {
    handoff_case_with_sdk(disposition, role_scope, initial_activation, None).await
}
pub(super) async fn handoff_case_with_sdk(
    disposition: OutgoingDisposition,
    role_scope: RoleScope,
    initial_activation: bool,
    sdk_algorithm: Option<&'static str>,
) {
    handoff_case_with_control(
        disposition,
        role_scope,
        initial_activation,
        sdk_algorithm,
        false,
        None,
        false,
        None,
    )
    .await;
}
async fn handoff_case_with_control(
    disposition: OutgoingDisposition,
    role_scope: RoleScope,
    initial_activation: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    host: Option<&crate::canonical_agent_rehearsal::Settings>,
    transport_recovery: bool,
    browser_kind: Option<&'static str>,
) {
    handoff_case_with_pilot(
        disposition,
        role_scope,
        initial_activation,
        sdk_algorithm,
        mcp,
        host,
        transport_recovery,
        browser_kind,
        None,
    )
    .await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
#[ignore = "single local signed native Session runtime pilot"]
async fn signed_native_session_observe_runtime_pilot() {
    assert_eq!(
        std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_PILOT").as_deref(),
        Ok("1")
    );
    assert!(std::env::var_os("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON").is_none());
    verify_signed_handoff_trial("projection").await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
#[ignore = "matched single-Session signed handoff comparison on the local Mac"]
async fn signed_native_session_observe_owner_comparison() {
    let mode = std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON")
        .expect("specify current or rust-owner");
    assert!(matches!(mode.as_str(), "current" | "rust-owner"));
    assert!(std::env::var_os("CONNECT_NATIVE_SESSION_HANDOFF_PILOT").is_none());
    verify_signed_handoff_trial(&mode).await;
}

#[cfg(feature = "test-support")]
async fn verify_signed_handoff_trial(mode: &str) {
    assert!(!crate::external_sdk_consumer::enabled());
    assert!(!super::super::sdk_controls::NodeMovementProbe::enabled());
    use futures_util::FutureExt;
    let pilot = PilotRun::start();
    let outcome = std::panic::AssertUnwindSafe(handoff_case_with_pilot(
        OutgoingDisposition::Observe,
        RoleScope::Session,
        false,
        Some("EdDSA"),
        false,
        None,
        false,
        None,
        Some(&pilot),
    ))
    .catch_unwind()
    .await;
    let report = pilot.report();
    eprintln!(
        "native-handoff-pilot-control {}",
        serde_json::to_string(&report).unwrap()
    );
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
    assert!(
        report.calibrated,
        "SQL statement trace must pass its positive control"
    );
    let route_scopes: &[&str] = if mode == "projection" {
        &["pilot_selected_route_decision", "physical_cut"]
    } else {
        &["physical_cut"]
    };
    for &name in route_scopes {
        let scope = report
            .scopes
            .get(name)
            .expect("pilot selection and physical cut must execute");
        assert!(
            scope.calls > 0 && scope.unwound == 0,
            "{name} did not execute normally"
        );
        assert_eq!(scope.sql.statements, 0, "{name} executed SQL");
    }
    if mode != "projection" {
        let reservation = report
            .scopes
            .get("reserve_original")
            .expect("record reservation");
        assert!(reservation.calls >= 1 && reservation.unwound == 0);
        assert_eq!(report.scopes["physical_cut"].inclusive_sql.statements, 0);
        for witness in [
            "rust_session_owner_reserved",
            "rust_session_owner_published",
            "rust_session_owner_routes_verified",
        ] {
            assert_eq!(
                report.marks.get(witness).map_or(0, |m| m.hits),
                u64::from(mode == "rust-owner"),
                "live ownership witness {witness}"
            );
        }
        if mode == "current" {
            assert!(reservation.inclusive_sql.select > 0);
            assert!(!report.scopes.contains_key("pilot_selected_route_decision"));
            assert!(!report.scopes.contains_key("rust_owner_signed_admission"));
        } else {
            let admission = &report.scopes["rust_owner_signed_admission"];
            assert!(admission.calls > 0 && admission.unwound == 0);
            assert_eq!(
                admission.inclusive_sql.statements, 0,
                "live admission must use Rust"
            );
        }
    }
    assert!(
        report
            .marks
            .get("command_ready")
            .is_some_and(|mark| mark.hits > 0),
        "the original needs a current readiness witness; retries may reobserve it"
    );
    for witness in [
        "sdk_submit",
        "sdk_reply",
        "sdk_terminal",
        "physical_published",
        "observed_audiences_valid",
        "required_media_observed",
        "fresh_sdk_recovered",
    ] {
        assert_eq!(
            report.marks.get(witness).map(|mark| mark.hits),
            Some(1),
            "missing or repeated witness {witness}"
        );
    }
}

#[cfg(feature = "test-support")]
thread_local! {
    /// Set by one test on its own current-thread runtime: the remote party
    /// changes their codec once the handoff is complete.
    static CODEC_AFTER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// After a handoff the new agent's prepared offer names only themselves. A
/// codec change of the remote party must not lose the new agent's sound.
#[tokio::test]
async fn production_a_codec_change_after_a_handoff_keeps_the_new_agent_audible() {
    CODEC_AFTER.set(true);
    handoff_case(OutgoingDisposition::Leave, RoleScope::Session, false).await;
}

/// The same change in the same call without a handoff, for comparison.
#[tokio::test]
async fn production_the_remote_party_changes_their_codec_without_a_handoff() {
    const PCMU: u8 = 0;
    const PCMA: u8 = 8;
    let (f, mut peers, cid) = super::public_call().await;
    super::later_guest::change_codec(&f, &mut peers, &cid, RA, "codec-voice").await;
    super::later_guest::talks(&mut peers, PA, RA, [PCMU, PCMA], 52_000).await;
    super::later_guest::talks(&mut peers, RA, PA, [PCMA, PCMU], 52_100).await;
    end_disjoint_private_fixture(f, peers, cid).await;
}

thread_local! {
    /// Set by one test on its own current-thread runtime.
    static BUSY_CUTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The switch meets a really held Session model after the durable Begin. The
/// same attempt must read its scene again and complete once.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_handoff_retries_its_own_switch_after_a_busy_session_model() {
    for busy in [1, 3] {
        for (outgoing, scope) in [
            (OutgoingDisposition::Observe, RoleScope::Session),
            (OutgoingDisposition::Leave, RoleScope::Session),
        ] {
            BUSY_CUTS.set(busy);
            handoff_case_with_sdk(outgoing, scope, false, Some("EdDSA")).await;
            assert_eq!(BUSY_CUTS.get(), 0, "the case armed the server");
        }
    }
}

async fn handoff_case_with_pilot(
    disposition: OutgoingDisposition,
    role_scope: RoleScope,
    initial_activation: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    host: Option<&crate::canonical_agent_rehearsal::Settings>,
    transport_recovery: bool,
    browser_kind: Option<&'static str>,
    pilot: Option<&PilotRun>,
) {
    assert!(!transport_recovery || (mcp && host.is_none()));
    assert!(
        !transport_recovery || cfg!(feature = "test-support"),
        "live transport-recovery fixture requires the test-support feature"
    );
    assert!(browser_kind.is_none() || transport_recovery);
    if std::env::var_os("CONNECT_GATE6_NATIVE_DIAGNOSTICS").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        let _ = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "warn".into()),
            )
            .try_init();
    }
    let (running, browser_setup, source_config) = if let Some(algorithm) = sdk_algorithm {
        let f = if let Some(settings) = host {
            Fixture::with_native_mcp_in(algorithm, 16, settings.state_parent()).await
        } else if mcp {
            Fixture::with_native_mcp(algorithm, 16).await
        } else {
            Fixture::with_native_end_scope(algorithm, 16).await
        };
        let (f, setup) = if let Some(kind) = browser_kind {
            let (f, setup) = browser_recovery::configure(f, kind).await;
            (f, Some(setup))
        } else {
            (f, None)
        };
        let (running, (), source) = codecs::setup_handoff_with_source(f).await;
        (running, setup, Some(source))
    } else {
        (codecs::setup().await, None, None)
    };
    let codecs::Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = running;
    #[cfg(feature = "test-support")]
    let busy_cuts = {
        let left = f.server.service.busy_handoff_cuts_for_test().unwrap();
        left.store(BUSY_CUTS.take(), std::sync::atomic::Ordering::Release);
        left
    };
    // Hold the actual projection mutex of a disjoint Session through the direct
    // native handoff and the subsequent decoded audio probes.
    #[cfg(feature = "test-support")]
    let _held_other_session = if sdk_algorithm.is_none() && !initial_activation {
        Some(
            f.server
                .service
                .hold_canonical_roles_for_test("cos03-held-other-session")
                .await
                .unwrap(),
        )
    } else {
        None
    };
    let mut browser_control = if let Some(setup) = browser_setup {
        Some(browser_recovery::Worker::start(&f, setup).await)
    } else {
        None
    };
    if let Some(settings) = host {
        settings.retain_state(&f);
    }
    let case_context = json!({"algorithm":f.client.signing_algorithm,"outgoing":disposition,
        "role_scope":role_scope,"initial_activation":initial_activation,"mcp":mcp,"actual_host":host.is_some(),"browser_control":browser_kind});
    let room = clients[1]
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let pid = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let pa = clients.pop().unwrap();
    let ra = clients.pop().unwrap();
    let make = |client, identity: String, participant, id: &str, h| Peer {
        client,
        config: None,
        identity,
        participant,
        id: id.into(),
        handle: h,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    };
    let mut peers = vec![
        make(
            ra,
            f.peer.identity_id.clone(),
            pid(&f.peer.identity_id),
            "codec-source",
            sh,
        ),
        make(
            pa,
            f.client.identity_id.clone(),
            pid(&f.client.identity_id),
            "codec-target",
            th,
        ),
    ];
    if !initial_activation {
        // A fresh movement requires active engagement. Establish it with the
        // original duplex pair before adding a private-only participant.
        probe(&mut peers, RA, &[PA], "handoff-before-enrollment-forward").await;
        probe(&mut peers, PA, &[RA], "handoff-before-enrollment-reverse").await;
        session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    }
    let candidate = enroll_scoped(
        &f,
        &mut peers[PA].client,
        &cid,
        "handoff-human",
        221,
        false,
        true,
    )
    .await;
    peers.push(candidate);
    peers[RA].config = source_config;
    peers[PA].config = Some(f.client.clone());
    #[cfg(feature = "test-support")]
    let updates_setup =
        if pilot.is_some() && std::env::var_os("CONNECT_NATIVE_SESSION_UPDATE_MODE").is_some() {
            Some(pilot_updates::Setup::enroll(&f, &cid, &mut peers[PA].client).await)
        } else {
            None
        };

    if initial_activation {
        // The third Participant has accepted before either public source
        // supplies real flow. It cannot be covered by the other two.
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            RA,
            &[PA],
            "initial-handoff-public-forward",
        )
        .await;
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            PA,
            &[RA],
            "initial-handoff-public-reverse",
        )
        .await;
        let (view, flows, started) = f
            .server
            .service
            .session_activation_for_test(&cid, "native-session", 2)
            .await
            .unwrap();
        assert_eq!(view.state, "accepted");
        assert!(started.is_none());
        assert_eq!(
            flows
                .iter()
                .map(|flow| flow.connid.as_str())
                .collect::<Vec<_>>(),
            ["codec-source", "codec-target"]
        );
    }
    let group = begin(&f, &mut peers, &cid, "private-before-handoff", PA, RA, CA).await;
    handoff_probe(
        &f,
        &case_context,
        &mut peers,
        PA,
        &[CA],
        "handoff-private-forward",
    )
    .await;
    handoff_probe(
        &f,
        &case_context,
        &mut peers,
        CA,
        &[PA],
        "handoff-private-reverse",
    )
    .await;
    wait_state(&f, &group.key.id, &group.command.operation_id, true).await;
    #[cfg(feature = "test-support")]
    if let Some(trial) = pilot.filter(|_| {
        std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON").as_deref() == Ok("rust-owner")
    }) {
        // The prior operation's journal can reach Completed just before the
        // private transports finish promotion. Keep sending while the actual
        // consultation publishes its owner; no fixture state is injected.
        let installed = async {
            while trial.mark_instant("rust_session_owner_installed").is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        with_live_media(
            &mut peers,
            None,
            tokio::time::timeout(Duration::from_secs(5), installed),
        )
        .await
        .expect("completed private consultation must install its live Session owner");
    }
    if transport_recovery {
        let mut observer =
            crate::canonical_mcp::TransitionProbe::observe(&f, &group.command, &group.key.token)
                .await;
        with_live_media(
            &mut peers,
            None,
            observer.reconnect_readonly("completed", 3),
        )
        .await;
        observer.close_readonly().await;
        if let Some(browser) = &mut browser_control {
            let observed = with_live_media(
                &mut peers,
                None,
                browser.recover(&f, &group.command, &group.key.token, "completed"),
            )
            .await;
            assert_eq!(observed["record_id"], group.record);
        }
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            PA,
            &[CA],
            "reconnect-live-consult-forward",
        )
        .await;
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            CA,
            &[PA],
            "reconnect-live-consult-reverse",
        )
        .await;
    }
    let initial_flows = if initial_activation {
        let (view, flows, start) = tokio::time::timeout(
            Duration::from_secs(5),
            f.server
                .service
                .session_activation_for_test(&cid, "native-session", 3),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            view.state, "accepted",
            "a private consultation is not public group readiness"
        );
        assert!(start.is_none());
        assert_eq!(flows.len(), 3);
        assert_eq!(
            flows
                .iter()
                .map(|flow| flow.connid.as_str())
                .collect::<std::collections::BTreeSet<_>>(),
            peers.iter().map(|peer| peer.id.as_str()).collect()
        );
        Some(flows)
    } else {
        None
    };
    let target_op = format!("offer-{}", peers[CA].id);
    let policy = peers[CA]
        .client
        .operation_get(
            &target_op,
            CommandScope {
                conversation_id: Some(cid.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let policy = serde_json::to_value(policy).unwrap()["record_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.handoff".into(), "operation.cancel".into()]);
    let key = f
        .server
        .store
        .issue(
            &peers[PA].identity,
            scope,
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    let mut cfg = canonical_http_config(&f);
    cfg.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
    let before = peers[PA]
        .client
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let command = TransitionCommand {
        operation_id: "native-public-handoff".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        connection_id: Some(peers[PA].id.clone()),
        expected_revision: revision(&f),
        intent: TransitionIntent::Handoff {
            source_participant: peers[PA].participant.clone(),
            target_participant: peers[CA].participant.clone(),
            retained_connid: peers[RA].id.clone(),
            candidate_connid: Some(peers[CA].id.clone()),
            outgoing: disposition,
            role_scope,
            expected_conversation_revision: (role_scope == RoleScope::Conversation)
                .then_some(before.revision),
        },
        payload_extensions: std::collections::BTreeMap::from([
            ("policy_ref".into(), json!(policy)),
            ("consultation_record_id".into(), json!(group.record)),
        ]),
    };
    if disposition == OutgoingDisposition::Observe && role_scope == RoleScope::Session {
        let corpus = transfer_traces();
        let negative = &corpus["refusal"];
        assert_eq!(negative["id"], "M21");
        assert_eq!(negative["problem"], "forbidden");
        assert_eq!(negative["published"], false);
        assert_eq!(negative["omit"], "consultation_record_id");
        for (id, missing_private_reference, code) in [
            ("refused-copied-policy", false, "forbidden"),
            (negative["operation"].as_str().unwrap(), true, "forbidden"),
        ] {
            let mut refused = command.clone();
            refused.operation_id = id.into();
            if !missing_private_reference {
                refused
                    .payload_extensions
                    .insert("policy_ref".into(), json!(group.record));
            } else {
                assert!(refused
                    .payload_extensions
                    .remove(negative["omit"].as_str().unwrap())
                    .is_some());
            }
            if mcp {
                crate::canonical_mcp::TransitionProbe::submit(&f, &refused, &key.token)
                    .await
                    .failed_and_close(code)
                    .await;
            } else {
                controller.transition(refused.clone()).await.unwrap();
            }
            let saved = operation_watch::observe(
                &f,
                &key.id,
                id,
                operation_watch::Need::State(OperationState::Failed),
                Duration::from_secs(5),
            )
            .await;
            let failed = controller
                .operation_get(
                    id,
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let failed = serde_json::to_value(failed).unwrap();
            assert_eq!(failed["record_id"], saved.record_id);
            assert_eq!(failed["state"], "failed");
            assert_eq!(
                failed["problem"],
                json!({"code":code,"source":"native-handoff"})
            );
            assert!(saved.effects.is_empty());
            assert!(saved.result.is_none());
            let replay = controller.transition(refused).await.unwrap();
            assert_eq!(serde_json::to_value(replay).unwrap()["state"], "failed");
        }
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            PA,
            &[CA],
            "handoff-refused-keeps-private-forward",
        )
        .await;
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            CA,
            &[PA],
            "handoff-refused-keeps-private-reverse",
        )
        .await;
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            RA,
            &[],
            "handoff-refused-keeps-remote-held",
        )
        .await;
    }
    // Capture the actual live Core identity before a Leave removes the
    // mapping. A retired offer cannot be rediscovered by logical ID alone.
    let leaving_origin = (disposition == OutgoingDisposition::Leave).then(|| {
        f.server
            .store
            .held_origin_for_test(&command.session_id, &peers[PA].id)
            .unwrap()
    });
    let recovery_probe = if transport_recovery {
        // Keep the actual admitted handoff pending at its existing coordinator
        // mutex while controller peers close/reopen. No grants, metadata facts
        // or media routes are invented, and packet readers remain unheld.
        #[cfg(feature = "test-support")]
        let roles = f
            .server
            .service
            .hold_canonical_roles_for_test(&command.session_id)
            .await
            .unwrap();
        let mut probe =
            crate::canonical_mcp::TransitionProbe::submit(&f, &command, &key.token).await;
        let admitted = status(&f, &key.id, &command.operation_id).await;
        with_live_media(&mut peers, None, probe.reconnect_readonly("accepted", 3)).await;
        if let Some(browser) = &mut browser_control {
            let observed = with_live_media(
                &mut peers,
                None,
                browser.recover(&f, &command, &key.token, "accepted"),
            )
            .await;
            assert_eq!(observed["record_id"], admitted.record_id);
        }
        let pending = status(&f, &key.id, &command.operation_id).await;
        assert_eq!(pending.state, OperationState::Accepted);
        assert!(pending.effects.is_empty());
        assert_eq!(pending.record_id, admitted.record_id);
        assert_eq!(pending.expires_at, admitted.expires_at);
        assert_eq!(pending.expected_revision, admitted.expected_revision);
        assert_eq!(pending.revision, admitted.revision);
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            PA,
            &[CA],
            "reconnect-pending-handoff-forward",
        )
        .await;
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            CA,
            &[PA],
            "reconnect-pending-handoff-reverse",
        )
        .await;
        #[cfg(feature = "test-support")]
        drop(roles);
        Some(probe)
    } else {
        None
    };
    #[cfg(feature = "test-support")]
    let held_record = if role_scope == RoleScope::Session
        && sdk_algorithm.is_none()
        && !mcp
        && !initial_activation
        && !transport_recovery
    {
        let pause = f
            .server
            .service
            .pause_canonical_handoff_recording_for_test(&command.operation_id)
            .unwrap();
        controller.transition(command.clone()).await.unwrap();
        let leaving = disposition == OutgoingDisposition::Leave;
        with_live_media(&mut peers, leaving.then_some(PA), async {
            tokio::time::timeout(Duration::from_secs(8), pause.entered())
                .await
                .unwrap()
        })
        .await;
        let pending = status(&f, &key.id, &command.operation_id).await;
        assert_eq!(pending.state, OperationState::Preparing);
        assert_eq!(pending.effects.len(), 1);
        assert_eq!(pending.effects[0].state, EffectState::Submitting);
        assert!(pending.result.is_none());
        assert_eq!(installed_private_endpoints(&f), 0);
        if leaving {
            let old = leaving_origin
                .as_ref()
                .unwrap()
                .runtime_connection_id()
                .to_owned();
            let model = f
                .server
                .service
                .canonical_session_metadata_for_test("native-session")
                .unwrap();
            assert!(
                !model
                    .read()
                    .unwrap()
                    .connections
                    .contains_key(&rvoip_core::ids::ConnectionId::from_string(old),),
                "Leave must retire the exact old Core connection before the receipt"
            );
            peers[PA].live = false;
        }
        with_private_writer_and_sql_held(&f, &cid, async {
            // Force the ordinary physical pair past the old five-second
            // planning snapshot, with both original control owners held.
            tokio::time::sleep(Duration::from_secs(6)).await;
            let expected = |endpoint| {
                if leaving {
                    vec![endpoint]
                } else {
                    vec![endpoint, PA]
                }
            };
            for (source, receiver, phase) in [
                (RA, CA, "held-handoff-retained-to-incoming"),
                (CA, RA, "held-handoff-incoming-to-retained"),
            ] {
                let packets =
                    probe_sequences(&mut peers, source, &expected(receiver), phase, true).await;
                assert!(
                    packets
                        .iter()
                        .filter(|packet| {
                            packet.receiver == receiver
                                && packet.non_silent
                                && packet.decoded_samples == 160
                        })
                        .count()
                        > 10
                );
            }
            if !leaving {
                probe(&mut peers, PA, &[], "held-handoff-observer-cannot-publish").await;
            }
        })
        .await;
        pause.release();
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
        let completed = wait_state(&f, &key.id, &command.operation_id, true).await;
        assert_eq!(completed.record_id, pending.record_id);
        assert_eq!(completed.effects.len(), 1);
        assert_eq!(completed.effects[0].attempt, 1);
        Some(completed)
    } else {
        None
    };
    #[cfg(not(feature = "test-support"))]
    let held_record: Option<OperationRecord> = None;
    #[cfg(feature = "test-support")]
    let comparison_owner = if pilot.is_some()
        && std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON").as_deref() == Ok("rust-owner")
    {
        // Obtain the installed owner from the live server. The fixture only reads it.
        let owner = f
            .server
            .store
            .native_session_owner(&command.session_id)
            .expect("transfer from the decoded consultation must precede submission");
        assert!(!owner.published());
        let edges = [(PA, CA), (CA, PA)].map(|(s, r)| (peers[s].id.clone(), peers[r].id.clone()));
        assert_eq!(owner.routes(), std::collections::BTreeSet::from(edges));
        let original_role = owner
            .presence_role(&peers[PA].id)
            .expect("private speaker")
            .to_owned();
        assert_ne!(original_role, "observer");
        Some((owner, original_role))
    } else {
        None
    };
    if pilot.is_some() {
        f.server
            .store
            .check_native_handoff_pilot_sql_tracing_for_test()
            .unwrap();
    }
    #[cfg(feature = "test-support")]
    let updates = if let Some(setup) = updates_setup {
        Some(setup.subscribe(&f, &cid, &peers).await)
    } else {
        None
    };
    let (sdk_probe, mcp_probe, record) = if let Some(record) = held_record {
        (None, None, record)
    } else {
        let control = async {
            let mcp_probe = if recovery_probe.is_some() {
                recovery_probe
            } else if let Some(settings) = host {
                Some(crate::canonical_agent_rehearsal::submit(&f, &command, settings).await)
            } else if mcp {
                Some(crate::canonical_mcp::TransitionProbe::submit(&f, &command, &key.token).await)
            } else {
                None
            };
            let sdk_probe = if sdk_algorithm.is_some() && !mcp {
                let record_event = |event| {
                    if let Some(pilot) = pilot {
                        if event == "sdk_submit" {
                            if std::env::var_os("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON")
                                .is_some()
                            {
                                let setup = pilot.report();
                                let candidate =
                                    std::env::var("CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON")
                                        .as_deref()
                                        == Ok("rust-owner");
                                eprintln!(
                                    "native-handoff-comparison-setup {}",
                                    serde_json::to_string(&setup).unwrap()
                                );
                                assert_eq!(
                                    setup
                                        .marks
                                        .get("rust_session_owner_installed")
                                        .map_or(0, |m| m.hits),
                                    u64::from(candidate),
                                    "mode must match the pre-command authority"
                                );
                            }
                            pilot.reset_after_calibration();
                        }
                        mark(event);
                    }
                };
                Some(
                    super::sdk_movements::handoff(&f, &command, &key.token, &group, record_event)
                        .await,
                )
            } else if !mcp {
                controller.transition(command.clone()).await.unwrap();
                None
            } else {
                None
            };
            let record = if pilot.is_some() {
                let signed_record = sdk_probe
                    .as_ref()
                    .unwrap()
                    .wait_for_pilot_completion()
                    .await;
                mark("sdk_terminal");
                // A single independent observer checks the durable witness after
                // the real signed SDK wait. It never drives pilot completion.
                let record = status(&f, &key.id, &command.operation_id).await;
                assert_eq!(record.record_id, signed_record);
                assert_eq!(record.state, OperationState::Completed);
                record
            } else {
                wait_state(&f, &key.id, &command.operation_id, true).await
            };
            (sdk_probe, mcp_probe, record)
        };
        if initial_activation {
            // This separate contract intentionally proves historical observed flow
            // without sending another packet before public activation.
            control.await
        } else if let Some(pilot) = pilot {
            pilot_audio::observe(pilot, &mut peers, control).await
        } else {
            with_live_media(
                &mut peers,
                (disposition == OutgoingDisposition::Leave).then_some(PA),
                control,
            )
            .await
        }
    };
    #[cfg(feature = "test-support")]
    if let Some(updates) = updates {
        updates
            .finish(&cid, pilot.expect("instrumented Rust-owner handoff"))
            .await;
    }
    #[cfg(feature = "test-support")]
    if let Some((owner, original_role)) = comparison_owner {
        assert!(owner.published());
        assert_eq!(owner.presence_role(&peers[PA].id), Some("observer"));
        assert_eq!(
            owner.presence_role(&peers[CA].id),
            Some(original_role.as_str())
        );
        let edges = [(RA, CA), (CA, RA), (RA, PA), (CA, PA)]
            .map(|(s, r)| (peers[s].id.clone(), peers[r].id.clone()));
        assert_eq!(owner.routes(), std::collections::BTreeSet::from(edges));
        mark("rust_session_owner_routes_verified");
    }
    let wire = controller
        .operation_get(
            &command.operation_id,
            CommandScope {
                conversation_id: Some(cid.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let wire = serde_json::to_value(wire).unwrap();
    assert_eq!(wire["state"], "completed");
    assert_eq!(wire["record_id"], record.record_id);
    assert_eq!(wire["result"], record.result.as_ref().unwrap().clone());
    assert_eq!(record.effects.len(), 1);
    assert_eq!(record.effects[0].attempt, 1);
    if let Some(browser) = &mut browser_control {
        with_live_media(
            &mut peers,
            (disposition == OutgoingDisposition::Leave).then_some(PA),
            browser.completed(&command, &record.record_id),
        )
        .await;
    }
    if let Some(probe) = &mcp_probe {
        probe.completed(&record).await;
    }
    if let Some(probe) = sdk_probe {
        super::sdk_movements::handoff_completed(
            &f,
            probe,
            &command,
            record.result.as_ref().unwrap(),
        )
        .await;
        if pilot.is_some() {
            mark("fresh_sdk_recovered");
        }
    }
    if let Some(old) = leaving_origin {
        let model = f
            .server
            .service
            .canonical_session_metadata_for_test("native-session")
            .unwrap();
        assert!(
            !model.read().unwrap().connections.contains_key(
                &rvoip_core::ids::ConnectionId::from_string(old.runtime_connection_id().to_owned())
            ),
            "a committed Leave must retire the original Core connection"
        );
        match f.server.store.try_native_connection_current(&old) {
            Ok(current) => assert!(!current),
            Err(error) => assert_eq!(error.code, "forbidden"),
        }
    }
    if let Some(before) = initial_flows {
        let (view, flows, start) = tokio::time::timeout(
            Duration::from_secs(5),
            f.server
                .service
                .session_activation_for_test(&cid, "native-session", 2),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(view.state, "active");
        let start = start.expect("promotion must reuse previously observed flow without new input");
        let surviving = before
            .into_iter()
            .filter(|flow| flow.connid != peers[PA].id)
            .collect::<Vec<_>>();
        assert_eq!(flows, surviving);
        assert_eq!(start.active_connections, surviving);
        assert_eq!(
            start
                .participants_present
                .iter()
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from([&peers[RA].participant, &peers[CA].participant])
        );
        assert_eq!(
            start
                .active_connections
                .iter()
                .map(|c| c.connid.as_str())
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from([peers[RA].id.as_str(), peers[CA].id.as_str()])
        );
        let db = rusqlite::Connection::open_with_flags(
            &f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let starts = participants::observed_lifecycle(&db, &cid)
            .into_iter()
            .filter_map(|event| match event {
                connect_protocol::events::JournalData::SessionStarted(fact) => Some(fact),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(starts, [start]);
    }
    let result = record.result.as_ref().unwrap();
    assert_eq!(result["retained_connection_ids"], json!([peers[RA].id]));
    assert_eq!(result["admitted_connection_ids"], json!([peers[CA].id]));
    assert_eq!(result["native_handoff"]["role_scope"], json!(role_scope));
    let after = peers[CA]
        .client
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    for index in [PA, CA] {
        let old = before
            .participants
            .iter()
            .find(|p| p.participant_id == peers[index].participant)
            .unwrap();
        let new = after
            .participants
            .iter()
            .find(|p| p.participant_id == peers[index].participant)
            .unwrap();
        let expected = if role_scope == RoleScope::Conversation {
            if index == PA {
                "observer"
            } else {
                before
                    .participants
                    .iter()
                    .find(|p| p.participant_id == peers[PA].participant)
                    .unwrap()
                    .role
                    .as_str()
            }
        } else {
            old.role.as_str()
        };
        assert_eq!(new.role, expected);
    }
    assert_eq!(
        after.revision,
        before.revision + u64::from(role_scope == RoleScope::Conversation)
    );
    if disposition == OutgoingDisposition::Leave {
        peers[PA].live = false;
    }
    let remote_receivers = if disposition == OutgoingDisposition::Observe {
        vec![CA, PA]
    } else {
        vec![CA]
    };
    let incoming_receivers = if disposition == OutgoingDisposition::Observe {
        vec![RA, PA]
    } else {
        vec![RA]
    };
    handoff_probe(
        &f,
        &case_context,
        &mut peers,
        RA,
        &remote_receivers,
        "handoff-retained-remote",
    )
    .await;
    handoff_probe(
        &f,
        &case_context,
        &mut peers,
        CA,
        &incoming_receivers,
        "handoff-incoming-speaker",
    )
    .await;
    if CODEC_AFTER.take() {
        // The remote party changes the codec of their own voice. The change
        // reads their sources anew, and the new agent must stay among them.
        const PCMU: u8 = 0;
        const PCMA: u8 = 8;
        super::later_guest::change_codec(&f, &mut peers, &cid, RA, "codec-voice").await;
        super::later_guest::talks(&mut peers, CA, RA, [PCMU, PCMA], 51_000).await;
        super::later_guest::talks(&mut peers, RA, CA, [PCMA, PCMU], 51_100).await;
        for p in peers {
            if p.live {
                p.client.shutdown().await.unwrap();
            }
        }
        wait_slots(&f, 0).await;
        let movement_controller = super::sdk_movements::before_shutdown(&f).await;
        f.server.shutdown().await.unwrap();
        super::sdk_movements::shutdown_joined(movement_controller);
        return;
    }
    if disposition == OutgoingDisposition::Observe {
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            PA,
            &[],
            "handoff-observer-cannot-publish",
        )
        .await;
    }
    // Wait beyond both planning/attempt reader intervals. Continued audio
    // follows current physical lifetime policy, never retained command reads.
    tokio::time::sleep(Duration::from_secs(5)).await;
    handoff_probe(
        &f,
        &case_context,
        &mut peers,
        RA,
        &remote_receivers,
        "handoff-after-reader-expiry",
    )
    .await;
    if disposition == OutgoingDisposition::Observe {
        peers[PA].client.close();
        peers[PA].live = false;
        tokio::time::sleep(Duration::from_millis(300)).await;
        handoff_probe(
            &f,
            &case_context,
            &mut peers,
            RA,
            &[CA],
            "handoff-survives-outgoing-observer-eof",
        )
        .await;
    }
    wait_slots(&f, 2).await;
    let snapshot = controller
        .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let snapshot = serde_json::to_value(snapshot).unwrap();
    let outgoing = snapshot["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "connection" && item["data"]["connection_id"] == peers[PA].id)
        .unwrap();
    assert_eq!(outgoing["data"]["state"], "retired");
    if let Some(probe) = mcp_probe {
        probe.replay_and_close().await;
    } else {
        controller.transition(command).await.unwrap();
    }
    assert_eq!(
        status(&f, &key.id, "native-public-handoff").await.effects[0].attempt,
        1
    );
    #[cfg(feature = "test-support")]
    assert_eq!(
        busy_cuts.load(std::sync::atomic::Ordering::Acquire),
        0,
        "every armed switch met the held model"
    );
    for p in peers {
        p.client.shutdown().await.unwrap();
    }
    wait_slots(&f, 0).await;
    if let Some(browser) = browser_control {
        browser.close(&f).await;
    }
    let movement_controller = super::sdk_movements::before_shutdown(&f).await;
    f.server.shutdown().await.unwrap();
    super::sdk_movements::shutdown_joined(movement_controller);
}

#[tokio::test]
async fn production_mcp_handoff_keeps_decoded_native_audio_roles_original_recovery_and_one_effect()
{
    for algorithm in ["EdDSA", "ES256"] {
        for (outgoing, scope) in [
            (OutgoingDisposition::Observe, RoleScope::Session),
            (OutgoingDisposition::Leave, RoleScope::Session),
            (OutgoingDisposition::Observe, RoleScope::Conversation),
            (OutgoingDisposition::Leave, RoleScope::Conversation),
        ] {
            handoff_case_with_control(
                outgoing,
                scope,
                false,
                Some(algorithm),
                true,
                None,
                false,
                None,
            )
            .await;
            eprintln!("MCP handoff {algorithm}:outgoing={outgoing:?},scope={scope:?}, independent decoded native audio, original recovery, one effect, all owners joined");
        }
    }
}

#[tokio::test]
#[ignore = "Explicit single-scene diagnostic; not the full eight-scene qualification"]
async fn diagnostic_mcp_leave_conversation_handoff_scene() {
    handoff_case_with_control(
        OutgoingDisposition::Leave,
        RoleScope::Conversation,
        false,
        Some("EdDSA"),
        true,
        None,
        false,
        None,
    )
    .await;
}

pub(crate) async fn host_rehearsal(settings: &crate::canonical_agent_rehearsal::Settings) {
    handoff_case_with_control(
        OutgoingDisposition::Observe,
        RoleScope::Session,
        false,
        Some("EdDSA"),
        true,
        Some(settings),
        false,
        None,
    )
    .await;
}

#[tokio::test]
#[ignore = "explicit local native audio with repeated MCP control loss/reopen during live consult and admitted pending handoff; no model/provider"]
async fn production_live_native_consult_handoff_repeated_controller_reconnect() {
    for algorithm in ["EdDSA", "ES256"] {
        handoff_case_with_control(
            OutgoingDisposition::Leave,
            RoleScope::Session,
            false,
            Some(algorithm),
            true,
            None,
            true,
            None,
        )
        .await;
        eprintln!("Live controller recovery {algorithm}: three joined consult reopens, three joined accepted-handoff reopens, unchanged private duplex/retained remote, one completed handoff effect and joined owners");
    }
}

#[tokio::test]
#[ignore = "installed chrome; public BrowserTransportClient reconnect during live native consultation and accepted handoff; synthetic local media only"]
async fn production_chrome_owner_live_consult_handoff_eddsa() {
    handoff_case_with_control(
        OutgoingDisposition::Leave,
        RoleScope::Session,
        false,
        Some("EdDSA"),
        true,
        None,
        true,
        Some("chrome"),
    )
    .await;
}

#[tokio::test]
#[ignore = "installed chrome; public BrowserTransportClient reconnect during live native consultation and accepted handoff; synthetic local media only"]
async fn production_chrome_owner_live_consult_handoff_es256() {
    handoff_case_with_control(
        OutgoingDisposition::Leave,
        RoleScope::Session,
        false,
        Some("ES256"),
        true,
        None,
        true,
        Some("chrome"),
    )
    .await;
}

#[tokio::test]
#[ignore = "installed firefox; public BrowserTransportClient reconnect during live native consultation and accepted handoff; synthetic local media only"]
async fn production_firefox_owner_live_consult_handoff_eddsa() {
    handoff_case_with_control(
        OutgoingDisposition::Leave,
        RoleScope::Session,
        false,
        Some("EdDSA"),
        true,
        None,
        true,
        Some("firefox"),
    )
    .await;
}

#[tokio::test]
#[ignore = "installed firefox; public BrowserTransportClient reconnect during live native consultation and accepted handoff; synthetic local media only"]
async fn production_firefox_owner_live_consult_handoff_es256() {
    handoff_case_with_control(
        OutgoingDisposition::Leave,
        RoleScope::Session,
        false,
        Some("ES256"),
        true,
        None,
        true,
        Some("firefox"),
    )
    .await;
}
