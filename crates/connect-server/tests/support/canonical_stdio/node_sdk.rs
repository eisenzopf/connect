//! Installed typed Node package -> public Rust SDK + current canonical HTTP authority.
use super::*;
use base64::Engine;
use sha2::Digest;
use std::{os::unix::fs::PermissionsExt, path::PathBuf, process::Stdio};

#[tokio::test]
#[ignore = "Requires installed Node consumer via CONNECT_GATE6_NODE_CONSUMER under .local"]
async fn installed_typed_node_sdk_recovers_typed_operations_and_current_authority() {
    let script = PathBuf::from(std::env::var_os("CONNECT_GATE6_NODE_CONSUMER").unwrap())
        .canonicalize()
        .unwrap();
    let root = std::env::current_dir().unwrap();
    assert!(script.starts_with(root.join(".local").canonicalize().unwrap()));
    let project = script.parent().unwrap();
    for algorithm in ["EdDSA", "ES256"] {
        let mut f = Fixture::with_extra_scopes(
            algorithm,
            8,
            true,
            true,
            true,
            &["operation.cancel", "operation.reconcile"],
        )
        .await;
        f.server.shutdown().await.unwrap();
        f.config.limits.message_bytes = 65536;
        f.server = RunningCanonicalServer::start(f.config.clone())
            .await
            .unwrap();
        f.client.endpoint = f.server.address;
        crate::canonical_native_connections::ready_endpoint_with_capabilities(
            &f,
            vec!["audio".into(), "video".into(), "data".into()],
        )
        .await;
        let mut peer_scope = connect_store::Scope::collaboration(vec!["*".into()]);
        peer_scope.operations.extend([
            "stream.subscribe".into(),
            "stream.unsubscribe".into(),
            "connection.end".into(),
        ]);
        let sdk_config = connect_client::sdk::ClientConfig {
            control: f.client.clone(),
            tenant_id: "tnt_default".parse().unwrap(),
            native_video_feedback: false,
            application: Some(connect_client::application::ApplicationClientConfig {
                endpoint: f.server.http_address.unwrap(),
                credential: f.client.credential.clone(),
                expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
                timeout_ms: 4000,
            }),
        };
        let peer_control = crate::canonical_native_connections::party_with_scope(
            &f,
            &f.peer.identity_id,
            72,
            vec!["audio".into(), "video".into(), "data".into()],
            peer_scope,
        );
        let peer_sdk_config = connect_client::sdk::ClientConfig {
            control: peer_control.clone(),
            tenant_id: "tnt_default".parse().unwrap(),
            native_video_feedback: false,
            application: None,
        };
        let peer_native = f.temp.path().join("peer-sdk-client.toml");
        init::private_write(
            &peer_native,
            toml::to_string(&peer_sdk_config).unwrap().as_bytes(),
        )
        .unwrap();
        let native = f.temp.path().join("node-native.toml");
        let pid_file = f.temp.path().join("node-helper-pids");
        init::private_write(&native, toml::to_string(&sdk_config).unwrap().as_bytes()).unwrap();
        let wrapper = f.temp.path().join("owned-connect-wrapper");
        init::private_write(&wrapper, br#"#!/usr/bin/env python3
import os,sys,time
path=os.path.join(os.environ['CONNECT_G6_NODE_HELPER_DIR'],'helper-'+os.environ['CONNECT_G6_NODE_ALGORITHM']+'-'+str(os.getpid())+'.stderr')
fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
os.dup2(fd,2)
os.close(fd)
os.write(2,('owned-exec monotonic_ns='+str(time.monotonic_ns())+' pid='+str(os.getpid())+'\n').encode())
pid_file=os.environ['CONNECT_G6_NODE_PID_FILE']+('.validators' if sys.argv[1:]==['sdk-validate-envelope'] else '')
with open(pid_file,'a') as stream: stream.write(str(os.getpid())+'\n')
os.execv(os.environ['CONNECT_G6_NODE_CONNECT'],[os.environ['CONNECT_G6_NODE_CONNECT'],*sys.argv[1:]])
"#).unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        let input = f.temp.path().join("node-spec.json");
        init::private_write(
            &input,
            &serde_json::to_vec(&json!({
                "project":project,"av_fixture_dir":crate::language_media::fixtures(),"config":native,"executable":wrapper,"pid_file":pid_file,
                "peer_identity":f.peer.identity_id,"peer_config":peer_native,"http":format!("http://{}",f.server.http_address.unwrap()),
                "credential":f.client.credential,"algorithm":algorithm
            }))
            .unwrap(),
        )
        .unwrap();
        let stderr_path = project.join(format!("native-server-{algorithm}.stderr"));
        crate::warm_connect_helper().await;
        let mut child = tokio::process::Command::new("node")
            .arg(&script)
            .arg(&input)
            .env("CONNECT_G6_NODE_PID_FILE", &pid_file)
            .env("CONNECT_G6_NODE_HELPER_DIR", project)
            .env("CONNECT_G6_NODE_ALGORITHM", algorithm)
            .env("CONNECT_G6_NODE_CONNECT", env!("CARGO_BIN_EXE_connect"))
            .current_dir(project)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(std::fs::File::create(&stderr_path).unwrap()))
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut stdin = child.stdin.take().unwrap();
        async fn phase(
            lines: &mut Lines<BufReader<ChildStdout>>,
            expected: &str,
            algorithm: &str,
        ) -> Value {
            let started = tokio::time::Instant::now();
            let until = tokio::time::Instant::now() + Duration::from_secs(15);
            let mut checkpoint = "create".to_owned();
            loop {
                let line = match tokio::time::timeout_at(until, lines.next_line()).await {
                    Ok(line) => line.unwrap().expect("Node phase result"),
                    Err(_) => {
                        eprintln!(
                            "installed-typed-node-sdk-failure {}",
                            json!({"phase":"failed","checkpoint":checkpoint,"kind":"deadline","certainty":null,"command":null,"observedState":null,"observedKind":null,"observedCertainty":null,"observedHttpStatus":null,"line":null,"column":null})
                        );
                        panic!("Original Node phase deadline elapsed");
                    }
                };
                assert!(line.len() < 4096);
                let value: Value = serde_json::from_str(&line).unwrap();
                if value["phase"] == "progress" {
                    checkpoint = value["checkpoint"].as_str().unwrap().to_owned();
                    eprintln!(
                        "installed-typed-node-sdk-progress {}",
                        json!({"algorithm":algorithm,"checkpoint":checkpoint,"seconds":started.elapsed().as_secs_f64(),"deadline_seconds":15})
                    );
                    continue;
                }
                if value["phase"] == "failed" {
                    eprintln!("installed-typed-node-sdk-failure {}", value);
                }
                assert_eq!(value["phase"], expected);
                eprintln!(
                    "installed-typed-node-sdk-phase {}",
                    json!({"algorithm":algorithm,"phase":expected,"passed":true,"seconds":started.elapsed().as_secs_f64(),"deadline_seconds":15})
                );
                return value;
            }
        }
        // These are separate bounded functional scenarios. The installed
        // journey grew beyond the original single Session-only phase; preserve
        // every 4s SDK request and 15s absolute scenario deadline. The source
        // runner independently retains its 90s whole-function limit.
        let controls = phase(&mut lines, "controls-ready", algorithm).await;
        assert_eq!(controls["session_participants_accepted"], true);
        for field in [
            "incoming_original_hint",
            "incoming_session_decision",
            "incoming_close_control_live",
        ] {
            assert_eq!(controls[field], true);
        }
        let database = rusqlite::Connection::open_with_flags(
            &f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let source: String = database.query_row(
            "SELECT id FROM session_invitation_sources WHERE session_id='typed-node-solo' AND operation_id='typed-session-extend'", [], |row|row.get(0)
        ).unwrap();
        let count: u64 = database.query_row(
            "SELECT COUNT(*) FROM session_invitation_sources WHERE session_id='typed-node-solo' AND operation_id='typed-session-extend'", [], |row|row.get(0)
        ).unwrap();
        assert_eq!(count, 1);
        assert_ne!(source, "typed-session-extend");
        assert_eq!(
            controls["incoming_source_sha256"],
            hex::encode(sha2::Sha256::digest(source.as_bytes()))
        );
        drop(database);
        stdin.write_all(b"native\n").await.unwrap();
        let media_phase = phase(&mut lines, "media-complete", algorithm).await;
        assert_eq!(media_phase["native_av_utility_capture"], true);
        let av_source = crate::language_media::verify(
            &PathBuf::from(format!("{}.av-source", pid_file.display())),
            660.0,
            [false, false, true],
        )
        .await;
        let av_target = crate::language_media::verify(
            &PathBuf::from(format!("{}.av-target", pid_file.display())),
            440.0,
            [true, false, false],
        )
        .await;
        for name in [
            "native_media_negotiation",
            "native_rtp_local_queue",
            "native_data_typed_round_trip",
            "native_data_full_64k",
            "native_data_original_recovery",
            "native_data_one_effect_replay",
            "native_data_changed_intent_refused",
            "native_data_foreign_custody_refused",
        ] {
            assert_eq!(media_phase[name], true);
        }
        assert!(
            media_phase["native_clock_local_queue"].is_boolean()
                && media_phase["native_clock_unnegotiated_refused"].is_boolean()
        );
        assert_ne!(
            media_phase["native_clock_local_queue"],
            media_phase["native_clock_unnegotiated_refused"]
        );
        let native_phase = phase(&mut lines, "native-complete", algorithm).await;
        assert_eq!(native_phase["native_controls_completed"], true);
        stdin.write_all(b"finish\n").await.unwrap();
        let initial = phase(&mut lines, "initial", algorithm).await;
        assert_eq!(initial["reconciliation_evidence_refused"], true);
        assert_eq!(
            std::fs::metadata(&native).unwrap().permissions().mode() & 0o777,
            0o600
        );
        std::fs::write(&native, toml::to_string(&sdk_config).unwrap()).unwrap();
        stdin.write_all(b"restart\n").await.unwrap();
        let recovered = phase(&mut lines, "recovered", algorithm).await;
        assert_eq!(initial["record_id"], recovered["record_id"]);
        // Full causal metadata is an independent Store witness, not an
        // excluded legacy application operation or an invented canonical field.
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        for (operation_id, record_id, event_digest) in [
            (
                "typed-node-original-send",
                &initial["record_id"],
                &initial["event_id_sha256"],
            ),
            (
                "typed-node-events-resume-send",
                &recovered["events_resume_record_id"],
                &recovered["events_resume_event_id_sha256"],
            ),
        ] {
            let durable = f
                .server
                .store
                .execute_operation_action(
                    &actor.credential_id,
                    connect_protocol::transitions::OperationAction::Get {
                        operation_id: operation_id.into(),
                    },
                )
                .unwrap();
            assert_eq!(*record_id, durable.record_id);
            assert_eq!(durable.operation_id, operation_id);
            assert_eq!(durable.command_type, "send");
            assert_eq!(
                durable.state,
                connect_protocol::transitions::OperationState::Completed
            );
            assert_eq!(durable.conversation_id.as_deref(), initial["cid"].as_str());
            assert!(durable
                .causal_event_ids
                .iter()
                .any(|id| *event_digest == hex::encode(sha2::Sha256::digest(id.as_bytes()))));
        }
        for field in ["events_original_record", "events_cursor_persisted"] {
            assert_eq!(initial[field], true);
        }
        for field in [
            "events_resume_original_record",
            "events_resume_http_record",
            "events_resume_new_fact",
        ] {
            assert_eq!(recovered[field], true);
        }
        assert_eq!(
            std::fs::metadata(format!("{}.event-cursor", pid_file.display()))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        // Report through the independent recipient's public application client.
        // Message acceptance alone must not synthesize delivery evidence.
        let mut recipient = connect_client::application::ApplicationClient::open(
            connect_client::application::ApplicationClientConfig {
                endpoint: f.server.http_address.unwrap(),
                credential: peer_control.credential.clone(),
                expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
                timeout_ms: 4000,
            },
        )
        .await
        .unwrap();
        recipient
            .execute(
                connect_client::application::ApplicationOperation::try_from(
                    connect_protocol::Operation::MessageReceipt {
                        request_id: "typed-node-recipient-delivered".into(),
                        conversation_id: initial["cid"].as_str().unwrap().into(),
                        message_id: initial["message_id"].as_str().unwrap().into(),
                        state: connect_protocol::receipts::ClientReceiptState::Delivered,
                    },
                )
                .unwrap(),
            )
            .await
            .unwrap();
        stdin.write_all(b"receipts\n").await.unwrap();
        let receipts = phase(&mut lines, "receipts-observed", algorithm).await;
        assert_eq!(receipts["current_delivery_fact"], true);
        assert_eq!(receipts["http_same_delivery_fact"], true);
        for field in [
            "raw_signed_original_record",
            "raw_same_id_one_message",
            "raw_local_configuration_independent",
        ] {
            assert_eq!(receipts[field], true);
        }
        let mut read_reporter = CanonicalClient::open(peer_control.clone()).await.unwrap();
        let suppressed = read_reporter
            .report_read(
                "typed-node-recipient-read-suppressed",
                initial["cid"].as_str().unwrap(),
                initial["message_id"].as_str().unwrap(),
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        assert_eq!(
            suppressed.recorded,
            Some(connect_protocol::receipts::DeliveryState::Delivered)
        );
        // Only the recipient can opt in for its current membership. A read
        // claim cannot override the default preference to withhold read facts.
        recipient
            .execute(
                connect_client::application::ApplicationOperation::try_from(
                    connect_protocol::Operation::ReceiptPreferencesSet {
                        request_id: "typed-node-recipient-read-opt-in".into(),
                        conversation_id: initial["cid"].as_str().unwrap().into(),
                        delivery: true,
                        read: true,
                    },
                )
                .unwrap(),
            )
            .await
            .unwrap();
        drop(recipient);
        let reported = read_reporter
            .report_read(
                "typed-node-recipient-read",
                initial["cid"].as_str().unwrap(),
                initial["message_id"].as_str().unwrap(),
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        assert_eq!(
            reported.recorded,
            Some(connect_protocol::receipts::DeliveryState::Read)
        );
        read_reporter.shutdown().await.unwrap();
        stdin.write_all(b"read-receipt\n").await.unwrap();
        let read = phase(&mut lines, "read-observed", algorithm).await;
        assert_eq!(read["current_read_fact"], true);
        assert_eq!(read["http_same_read_fact"], true);
        let principal = f.server.store.authenticate(&f.client.credential).unwrap();
        let admin = f.server.store.authenticate(&f.admin).unwrap();
        let store = f.server.store.clone();
        tokio::task::spawn_blocking(move || store.revoke(&admin, &principal.credential_id))
            .await
            .unwrap()
            .unwrap();
        stdin.write_all(b"revoked\n").await.unwrap();
        let completed = phase(&mut lines, "completed", algorithm).await;
        assert_eq!(completed["raw_current_authority"], true);
        assert_eq!(completed["http_receipts_current_authority"], true);
        assert!(matches!(
            completed["http_receipts_status"].as_u64(),
            Some(401 | 403)
        ));
        let database = rusqlite::Connection::open_with_flags(
            &f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(
            database
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE id='typed-node-original-message'",
                    [],
                    |row| row.get::<_, u64>(0)
                )
                .unwrap(),
            1
        );
        assert_eq!(
            database
                .query_row(
                    "SELECT COUNT(*) FROM operations WHERE operation_id='typed-node-original-send'",
                    [],
                    |row| row.get::<_, u64>(0)
                )
                .unwrap(),
            1
        );
        assert_eq!(database.query_row(
            "SELECT COUNT(*) FROM operations WHERE operation_id='typed-node-unattributed-reconcile'",
            [], |row| row.get::<_,u64>(0),
        ).unwrap(),0);
        // Ordinary message acceptance journals a Message fact. Its original
        // logical ID and sender bind it to the same completed control receipt;
        // no operation_updated event is invented for this atomic mutation.
        for (operation_id, message_id, record_id, event_digest) in [
            (
                "typed-node-original-send",
                "typed-node-original-message",
                &initial["record_id"],
                &initial["event_id_sha256"],
            ),
            (
                "typed-node-events-resume-send",
                "typed-node-events-resume-message",
                &recovered["events_resume_record_id"],
                &recovered["events_resume_event_id_sha256"],
            ),
        ] {
            let (count, event_id): (u64, String) = database.query_row("SELECT COUNT(*),MIN(j.id) FROM visible_journal j JOIN operations o ON o.record_id=?1 WHERE j.recipient=o.owner_id AND j.conversation_id=o.conversation_id AND j.kind='message' AND j.message_id=?2 AND json_extract(j.data_json,'$.operation_id')=o.operation_id AND o.operation_id=?3 AND o.command_type='send' AND o.state='completed'", [record_id.as_str().unwrap(),message_id,operation_id], |row|Ok((row.get(0)?,row.get(1)?))).unwrap();
            assert_eq!(count, 1);
            assert_eq!(
                *event_digest,
                hex::encode(sha2::Sha256::digest(event_id.as_bytes()))
            );
        }
        for (table, field, id) in [
            ("messages", "id", "typed-node-events-resume-message"),
            (
                "operations",
                "operation_id",
                "typed-node-events-resume-send",
            ),
        ] {
            let count: u64 = database
                .query_row(
                    &format!("SELECT COUNT(*) FROM {table} WHERE {field}=?1"),
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 1);
        }
        assert_eq!(completed["events_current_authority_no_data"], true);
        assert!(matches!(
            completed["events_authority_outcome"].as_str(),
            Some("request-failed" | "original-source-ended")
        ));
        assert_eq!(completed["events_close_control_live"], true);
        for format in ["text", "json", "binary"] {
            let expected = match format {
                "text" => format!("🦀{}", "x".repeat(65532)).into_bytes(),
                "json" => serde_json::to_vec(&json!({"data":"x".repeat(65536-11)})).unwrap(),
                _ => (0..65536).map(|i| i as u8).collect::<Vec<_>>(),
            };
            assert_eq!(expected.len(), 65536);
            for (suffix, side) in [("message", "source"), ("return-message", "target")] {
                let message = format!("node-data-{format}-{suffix}");
                let (body, encoding): (String, String) = database
                    .query_row(
                        "SELECT body,body_encoding FROM messages WHERE id=?1 AND conversation_id=?2",
                        rusqlite::params![message, initial["cid"].as_str().unwrap()],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap();
                let bytes = if format == "binary" {
                    assert_eq!(encoding, "base64");
                    base64::engine::general_purpose::STANDARD
                        .decode(body)
                        .unwrap()
                } else {
                    assert_eq!(encoding, "utf8");
                    body.into_bytes()
                };
                assert_eq!(bytes, expected);
                let operation = format!(
                    "node-data-{format}-{}",
                    if side == "source" { "send" } else { "return" }
                );
                let connection = format!("node-data-{format}-{side}");
                let (count,state,record):(u64,String,String)=database.query_row("SELECT COUNT(*),MIN(o.state),MIN(o.record_id) FROM operations o WHERE o.operation_id=?1 AND o.connection_id=?2 AND o.command_type='message.send'",rusqlite::params![operation,connection],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
                let effects: u64 = database
                    .query_row(
                        "SELECT COUNT(*) FROM operation_effects WHERE operation_record_id=?1",
                        [record],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!((count, state.as_str(), effects), (1, "completed", 1));
            }
            assert_eq!(
                database
                    .query_row(
                        "SELECT COUNT(*) FROM messages WHERE id=?1",
                        [format!("node-data-{format}-changed")],
                        |r| r.get::<_, u64>(0)
                    )
                    .unwrap(),
                0
            );
        }
        drop(database);
        assert_eq!(completed["local_validators_joined"], 3);
        assert_eq!(completed["helpers_joined"], 5);
        drop(stdin);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(
            status.success(),
            "Node worker failed; inspect private stderr"
        );
        assert!(!std::fs::read_to_string(&stderr_path)
            .unwrap()
            .contains(&f.client.credential));
        assert!(!std::fs::read_to_string(&stderr_path)
            .unwrap()
            .contains(&peer_control.credential));
        for entry in std::fs::read_dir(project).unwrap() {
            let entry = entry.unwrap();
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(&format!("helper-{algorithm}-"))
            {
                assert_eq!(
                    entry.metadata().unwrap().permissions().mode() & 0o777,
                    0o600
                );
                assert!(!std::fs::read_to_string(entry.path())
                    .unwrap()
                    .contains(&f.client.credential));
                assert!(!std::fs::read_to_string(entry.path())
                    .unwrap()
                    .contains(&peer_control.credential));
            }
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while {
                let observed = f.server.service.canonical_runtime_snapshot().unwrap();
                observed.physical_peers != 0 || observed.media_readers != 0
            } {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        f.server.shutdown().await.unwrap();
        eprintln!(
            "installed-typed-node-sdk-witness {}",
            json!({"functional_phase_profile":"node-controls/11","decoded_language_av":[av_source,av_target],"original_and_resumed_causal_store_verified":true,"controls":controls,"media":media_phase,"native":native_phase,"native_data_independent_store":true,"servers_joined":2,"initial":initial,"recovered":recovered,"receipts":receipts,"completed":completed,"server_shutdown_joined":true,"physical_peers_drained":true,"media_readers_drained":true})
        );
    }
}
