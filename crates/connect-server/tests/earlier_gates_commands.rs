#![recursion_limit = "256"]
//! Commands of the 0.1 server on today's installed program: each one that no
//! longer runs says so by name and names what does the same thing today, and
//! what it names exists. `connect task-access` works with today's files.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use connect_client::application::{ApplicationClient, ApplicationClientConfig};
use connect_protocol::{tasks::*, Operation, Outcome};
use connect_server::cli::retired::{CONNECTED_APP, RETIRED};

#[path = "support/installed_program.rs"]
mod installed_program;
use installed_program::{connect, Installed};

fn listing(directory: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Lines that say "no current way yet". Both validators ruled that such a
/// line fails at the freeze: this list must be empty by then.
const NONE_YET: &[&[&str]] = &[&["voice-route"], &["vapi-task"]];

#[tokio::test]
async fn every_old_command_refuses_by_name_and_names_the_current_way() {
    let temp = tempfile::tempdir().unwrap();
    let fresh = temp.path().join("fresh");
    let made = connect(&["init", "--directory", fresh.to_str().unwrap()]).await;
    assert!(made.status.success());
    let before = listing(&fresh);
    let settings = std::fs::read_to_string(fresh.join("server.toml")).unwrap();
    let help = connect(&["--help"]).await;
    let help = String::from_utf8_lossy(&help.stdout).into_owned();

    // The test's own list of the old commands, so that a line dropped from
    // the program's table is noticed here.
    let table: Vec<String> = RETIRED.iter().map(|r| r.command.join(" ")).collect();
    assert_eq!(
        table,
        [
            "presence-init",
            "voice-route",
            "voice-ingress",
            "route",
            "vapi-task",
            "demo verify",
            "media-stdio"
        ]
    );
    let mut none_yet = Vec::new();
    for retired in RETIRED {
        let name = retired.command.join(" ");
        // With the files of today's installation, with no arguments, and
        // with the old subcommands: always the same refusal.
        let (operator_file, server_file) = (fresh.join("operator.toml"), fresh.join("server.toml"));
        let with_files = [
            retired.command,
            &[
                "--config",
                operator_file.to_str().unwrap(),
                "--server-config",
                server_file.to_str().unwrap(),
            ],
        ]
        .concat();
        let subcommand = [retired.command, &["serve", "--directory", "x"]].concat();
        for arguments in [retired.command.to_vec(), with_files, subcommand] {
            let out = connect(&arguments).await;
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(!out.status.success(), "{name} must refuse");
            assert!(
                said.contains(&format!("`connect {name}`")) && said.contains(retired.current),
                "{name} must refuse by name and name the current way: {said}"
            );
        }
        assert!(
            !help.contains(&format!("\n  {} ", retired.command[0])),
            "{name} must not be offered: {help}"
        );
        if retired.commands.is_empty() && retired.sections.is_empty() {
            none_yet.push(retired.command);
        }
        // What the message names exists in today's program.
        for command in retired.commands {
            let mut arguments = command.to_vec();
            arguments.push("--help");
            let out = connect(&arguments).await;
            assert!(
                out.status.success(),
                "{name} names `connect {}`, which today's program must know",
                command.join(" ")
            );
        }
        for section in retired.sections {
            // An empty section of a known name fails on what it lacks; a name
            // the settings do not know fails as an unknown field.
            let with_section = format!("{settings}\n[{section}]\n");
            let error =
                toml::from_str::<connect_server::canonical::CanonicalServerConfig>(&with_section)
                    .err()
                    .map(|error| error.to_string())
                    .unwrap_or_default();
            assert!(
                !error.contains("unknown field"),
                "{name} names [{section}], which today's settings must know: {error}"
            );
        }
    }
    let unknown = toml::from_str::<connect_server::canonical::CanonicalServerConfig>(&format!(
        "{settings}\n[no_such_section]\n"
    ))
    .err()
    .unwrap()
    .to_string();
    assert!(unknown.contains("unknown field"), "{unknown}");
    assert_eq!(none_yet, NONE_YET, "lines without a current way");
    assert_eq!(listing(&fresh), before, "a refused command writes nothing");
    assert_eq!(
        std::fs::read_to_string(fresh.join("server.toml")).unwrap(),
        settings
    );

    // The old preset is refused before anything is created.
    let preset = temp.path().join("connected");
    for example in [
        vec!["--example", "connected-app"],
        vec!["--example=connected-app"],
    ] {
        let arguments = [
            vec!["init", "--directory", preset.to_str().unwrap()],
            example,
        ]
        .concat();
        let out = connect(&arguments).await;
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains(CONNECTED_APP));
        assert!(!preset.exists());
    }
    // The preset it names works.
    let named = temp.path().join("review-loop");
    let out = connect(&[
        "init",
        "--directory",
        named.to_str().unwrap(),
        "--example",
        "review-loop",
    ])
    .await;
    assert!(out.status.success());
    assert!(named.join("reviews.toml").is_file());
}

async fn task(client: &mut ApplicationClient, command: TaskCommand) -> TaskOutcome {
    let operation = Operation::Task {
        request: Box::new(TaskRequest::new(command)),
    };
    let Outcome::Task(value) = client.execute(operation.try_into().unwrap()).await.unwrap() else {
        panic!("task")
    };
    *value
}

/// `connect task-access issue`, `export-native` and `revoke` with the
/// application file of today's installation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_access_issues_exports_and_revokes_a_grant_on_todays_installation() {
    use connect_client::{canonical::CanonicalClient, conversations::CreateRequest};
    let mut installed = Installed::start().await;
    let agent = installed.signed("agent").identity_id.clone();
    let reviews = installed.signed("reviews").identity_id.clone();
    let mut signed = CanonicalClient::open(installed.signed("reviews"))
        .await
        .unwrap();
    let mut create = CreateRequest::persistent(vec![agent.clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = signed
        .create_conversation("grant-room", create)
        .await
        .unwrap()
        .id;
    signed.close();

    // The developer's own credential with the right to own tasks and grants.
    let owner = connect_server::cli::credentials::with_task_management(connect_store::Scope {
        operations: installed_program::ORDINARY
            .iter()
            .map(|v| (*v).to_owned())
            .collect(),
        ..connect_store::Scope::collaboration(vec![])
    })
    .operations;
    let owner: Vec<&str> = owner.iter().map(String::as_str).collect();
    let developer = installed
        .credential(&reviews, "developer-key", &owner, &[&agent])
        .await;
    let file = installed.state.join("developer.application.toml");
    connect_server::cli::init::private_write(
        &file,
        toml::to_string_pretty(&developer).unwrap().as_bytes(),
    )
    .unwrap();
    let mut app = ApplicationClient::open(developer.clone()).await.unwrap();
    app.negotiate_tasks("connect:reviews@local", Some(&room))
        .await
        .unwrap();
    let expires_at = chrono::Utc::now().timestamp() + 300;
    let TaskOutcome::Record(record) = task(
        &mut app,
        TaskCommand::Create {
            request_id: "granted-task".into(),
            definition: TaskDefinition {
                conversation_id: room.clone(),
                scope: TaskScope {
                    operations: vec![TaskPermission::Inbox, TaskPermission::History],
                    recipients: vec![agent.clone()],
                    sms_enrollments: vec![],
                },
                expires_at,
                initiating_event_id: None,
            },
        },
    )
    .await
    else {
        panic!("record")
    };
    let request = TaskAccessRequest::new(TaskAccessCommand::Issue {
        request_id: "grant-by-command".into(),
        definition: GrantDefinition {
            task_id: record.id.clone(),
            binding: InvocationBinding {
                kind: InvocationKind::Native,
                adapter: "earlier-gates-command".into(),
                external_id: "grant-by-command".into(),
            },
            operations: vec![TaskPermission::Inbox],
            expires_at,
        },
    });
    let input = installed.state.join("grant-request.json");
    connect_server::cli::init::private_write(&input, &serde_json::to_vec(&request).unwrap())
        .unwrap();
    let grant = installed.state.join("grant.json");
    let exported = installed.state.join("granted.application.toml");
    let http = installed.http.to_string();
    let issued = connect(&[
        "task-access",
        "issue",
        "--config",
        file.to_str().unwrap(),
        "--http-address",
        &http,
        "--input",
        input.to_str().unwrap(),
        "--output",
        grant.to_str().unwrap(),
    ])
    .await;
    assert!(
        issued.status.success(),
        "{}",
        String::from_utf8_lossy(&issued.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&issued.stdout).unwrap();
    assert_eq!(report["task_id"], record.id.as_str());
    assert_eq!(report["status"], "issued");
    assert!(!String::from_utf8_lossy(&issued.stdout).contains(&developer.credential));
    let out = connect(&[
        "task-access",
        "export-native",
        "--config",
        file.to_str().unwrap(),
        "--grant-file",
        grant.to_str().unwrap(),
        "--output",
        exported.to_str().unwrap(),
    ])
    .await;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // The exported file holds the grant, not the developer's credential, and
    // reaches exactly its task.
    let granted = ApplicationClientConfig::load(&exported).unwrap();
    assert_ne!(granted.credential, developer.credential);
    for written in [&exported, &grant] {
        let bytes = std::fs::read(written).unwrap();
        assert!(
            !bytes
                .windows(developer.credential.len())
                .any(|window| window == developer.credential.as_bytes()),
            "the developer's credential is nowhere in {}",
            written.display()
        );
    }
    assert!(!String::from_utf8_lossy(&out.stdout).contains(&developer.credential));
    assert!(!String::from_utf8_lossy(&out.stderr).contains(&developer.credential));
    let mut holder = ApplicationClient::open(granted).await.unwrap();
    assert_eq!(
        holder.negotiate_task(&record.id).await.unwrap().id,
        record.id
    );
    // A file of the 0.1 kind is refused with the name of the file it needs.
    let old = connect(&[
        "task-access",
        "revoke",
        "--config",
        installed.state.join("reviews.toml").to_str().unwrap(),
        "--http-address",
        &http,
        "--grant-id",
        report["grant_id"].as_str().unwrap(),
    ])
    .await;
    assert!(!old.status.success());
    assert!(String::from_utf8_lossy(&old.stderr).contains("application.toml"));
    assert_eq!(
        holder.negotiate_task(&record.id).await.unwrap().id,
        record.id
    );
    let revoked = connect(&[
        "task-access",
        "revoke",
        "--config",
        file.to_str().unwrap(),
        "--http-address",
        &http,
        "--grant-id",
        report["grant_id"].as_str().unwrap(),
    ])
    .await;
    assert!(
        revoked.status.success(),
        "{}",
        String::from_utf8_lossy(&revoked.stderr)
    );
    assert!(holder.negotiate_task(&record.id).await.is_err());
    installed.stop().await;
}

/// Operator capability of gates 1 to 5 (row 25 of the lost table): renew the
/// server's TLS pair with one command, on an installation that today's
/// `connect init` made and on the installed program.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rotate_tls_renews_the_pair_of_todays_installation_and_old_trust_is_refused() {
    use connect_client::canonical::CanonicalClient;
    let mut installed = Installed::start().await;
    let server = installed.state.join("server.toml");
    let operator = installed.state.join("operator.toml");
    let rotate = |config: &std::path::Path, more: &[&str], kill: Option<&'static str>| {
        let mut arguments = vec![
            "rotate-tls".to_owned(),
            "--config".into(),
            config.to_str().unwrap().into(),
            "--server-config".into(),
            server.to_str().unwrap().into(),
        ];
        arguments.extend(more.iter().map(|value| (*value).to_owned()));
        async move {
            let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"));
            command.args(&arguments);
            if let Some(point) = kill {
                command.env("CONNECT_TEST_KILL_ROTATION", point);
            }
            command.output().await.unwrap()
        }
    };
    let said = |output: &std::process::Output| {
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    };
    let configuration = connect_server::canonical::CanonicalServerConfig::load(&server).unwrap();
    let (certificate, key) = (configuration.certificate, configuration.private_key);
    let pair = || {
        (
            std::fs::read(&certificate).unwrap(),
            std::fs::read(&key).unwrap(),
        )
    };
    let leftovers = |state: &std::path::Path| -> Vec<String> {
        listing(state)
            .into_iter()
            .filter(|name| name.contains(".rotating") || name.contains(".previous"))
            .collect()
    };
    let connects = |installed: &Installed, name: &str, trust: Option<&std::path::Path>| {
        let mut config = installed.signed(name);
        if let Some(trust) = trust {
            config.trust_certificate = trust.to_owned();
        }
        async move {
            let mut client = CanonicalClient::open(config).await?;
            client.list_conversations(Default::default()).await?;
            client.close();
            Ok::<(), connect_client::ClientError>(())
        }
    };
    let scratch = installed.temp.path().to_owned();
    let state = installed.state.clone();
    let keep = |name: &str, bytes: &[u8]| {
        let path = scratch.join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    // The operator's file names the address the server listens on, as it
    // does on any installation with a fixed port.
    let name_address = |address: std::net::SocketAddr| {
        let mut file: toml::Table =
            toml::from_str(&std::fs::read_to_string(&operator).unwrap()).unwrap();
        file.insert("endpoint".into(), address.to_string().into());
        std::fs::write(&operator, toml::to_string_pretty(&file).unwrap()).unwrap();
    };
    name_address(installed.address);
    let first = pair();
    let first_trust = keep("first-certificate.der", &first.0);
    let server_file = std::fs::read(&server).unwrap();
    let credential = installed.signed("reviews").credential.clone();
    let pid = installed.pid().to_string();
    // A connection that is open through every rotation.
    let mut open = CanonicalClient::open(installed.signed("agent"))
        .await
        .unwrap();
    open.list_conversations(Default::default()).await.unwrap();

    // Somebody who is not the operator renews nothing.
    let reviews_file = state.join("reviews.toml");
    let ordinary = rotate(&reviews_file, &["--reload-pid", &pid], None).await;
    assert!(!ordinary.status.success(), "only the operator rotates");
    assert_eq!(pair(), first, "a refused rotation changes nothing");
    // A running server is never left presenting a certificate that its own
    // client files no longer trust: without its process the command refuses.
    let unnamed = rotate(&operator, &[], None).await;
    assert!(!unnamed.status.success());
    assert!(
        said(&unnamed).contains("--reload-pid"),
        "{}",
        said(&unnamed)
    );
    assert_eq!(
        pair(),
        first,
        "refused while running without the process: nothing changes"
    );
    // Another program's process is never signalled.
    let own = std::process::id().to_string();
    let wrong = rotate(&operator, &["--reload-pid", &own], None).await;
    assert!(
        !wrong.status.success() && said(&wrong).contains("is not this connect program"),
        "another process is refused by name and gets no signal: {}",
        said(&wrong)
    );
    assert_eq!(pair(), first);
    // Neither is the server of another installation: it holds another lock.
    let mut neighbour = Installed::start().await;
    let other = neighbour.pid().to_string();
    let wrong = rotate(&operator, &["--reload-pid", &other], None).await;
    assert!(
        !wrong.status.success() && said(&wrong).contains("does not serve this installation"),
        "{}",
        said(&wrong)
    );
    assert_eq!(pair(), first);
    // The neighbour got no signal: its first reload is the one asked for now,
    // and it finds its own pair unchanged.
    assert!(neighbour.reload().await.contains("changed=false"));
    neighbour.stop().await;

    let rotated = rotate(&operator, &["--reload-pid", &pid], None).await;
    assert!(
        rotated.status.success(),
        "the command works on today's installation: {}",
        said(&rotated)
    );
    let told = installed.reloaded().await;
    assert!(
        told.contains("changed=true"),
        "the command made the running server take the new pair: {told}"
    );
    assert!(
        said(&rotated).contains("now presents the new certificate"),
        "the command saw the new certificate served: {}",
        said(&rotated)
    );
    let second = pair();
    assert_ne!(
        second.0, first.0,
        "a new certificate at the configured path"
    );
    assert_ne!(second.1, first.1, "a new key at the configured path");
    assert_eq!(
        std::fs::read(&server).unwrap(),
        server_file,
        "the server file is untouched"
    );
    assert!(
        leftovers(&state).is_empty(),
        "the copy of the old key is removed after success: {:?}",
        leftovers(&state)
    );
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&key).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "only the owner reads the key file");
    }
    for output in [&rotated.stdout, &rotated.stderr] {
        assert!(
            !output
                .windows(16)
                .any(|window| second.1.windows(16).any(|k| k == window))
                && !String::from_utf8_lossy(output).contains(key.to_str().unwrap()),
            "the key is in no output: {}",
            said(&rotated)
        );
    }
    open.list_conversations(Default::default())
        .await
        .expect("the reload cuts no open connection");
    for name in ["operator", "reviews", "agent"] {
        connects(&installed, name, None)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "{name}'s file trusts the certificate that the server now presents: {error:?}"
                )
            });
    }
    assert_eq!(installed.signed("reviews").credential, credential);
    assert!(
        connects(&installed, "reviews", Some(&first_trust))
            .await
            .is_err(),
        "a client still pinned to the old certificate is refused"
    );

    // A failure in the middle of writing: the new key is written, the new
    // certificate cannot be. The old pair stays whole and working.
    let blocked = beside_name(&certificate);
    std::fs::create_dir(&blocked).unwrap();
    let failed = rotate(&operator, &["--reload-pid", &pid], None).await;
    assert!(!failed.status.success(), "the rotation fails in the middle");
    assert_eq!(pair(), second, "the pair before the failure is whole");
    std::fs::remove_dir(&blocked).unwrap();
    assert!(
        leftovers(&state).is_empty(),
        "the failed rotation leaves no half-written key: {:?}",
        leftovers(&state)
    );
    connects(&installed, "reviews", None)
        .await
        .expect("after a failed rotation the server and its client files still agree");

    // The command is killed between its two switches: the new key is in
    // place and the old certificate still is. The running server keeps its
    // pair, also when told to reload, and a restart is not attempted here.
    let second_trust = keep("second-certificate.der", &second.0);
    let killed = rotate(&operator, &["--reload-pid", &pid], Some("between-switches")).await;
    assert!(!killed.status.success(), "killed between the switches");
    assert_ne!(pair().1, second.1, "the kill came after the first switch");
    assert_eq!(pair().0, second.0, "and before the second");
    assert_eq!(
        leftovers(&state).len(),
        3,
        "the old pair is kept under stated names: {:?}",
        leftovers(&state)
    );
    {
        use std::os::unix::fs::PermissionsExt;
        for name in leftovers(&state) {
            let mode = std::fs::metadata(state.join(&name))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0, "{name} is readable by its owner only");
        }
    }
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(installed.pid() as i32).unwrap(),
        rustix::process::Signal::HUP,
    )
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    connects(&installed, "reviews", Some(&second_trust))
        .await
        .expect("a reload with a certificate and key that do not match keeps the last pair");
    open.list_conversations(Default::default()).await.unwrap();
    // The next run of the command undoes the half-done switch and rotates.
    let finished = rotate(&operator, &["--reload-pid", &pid], None).await;
    assert!(finished.status.success(), "{}", said(&finished));
    assert!(installed.reloaded().await.contains("changed=true"));
    let third = pair();
    assert_ne!(third.0, second.0);
    assert!(leftovers(&state).is_empty(), "{:?}", leftovers(&state));
    connects(&installed, "agent", None)
        .await
        .expect("third pair, new connection");
    assert!(connects(&installed, "agent", Some(&second_trust))
        .await
        .is_err());
    open.list_conversations(Default::default())
        .await
        .expect("the same connection is open after three reloads");
    open.close();

    // Killed between its two last clean-up steps: both switches are done and
    // one copy, the old certificate's, is left. The pair at the paths is the
    // new one and whole; the next run must not put that old certificate back.
    let cleaning = rotate(
        &operator,
        &["--reload-pid", &pid],
        Some("between-clean-ups"),
    )
    .await;
    assert!(
        !cleaning.status.success(),
        "killed between the clean-up steps"
    );
    assert_eq!(leftovers(&state), ["certificate.der.previous"]);
    let fourth = pair();
    assert_ne!(fourth, third);
    // A next run that fails right after looking at what the killed run
    // left: certificate and key at the paths are still the new pair.
    std::fs::create_dir(&blocked).unwrap();
    let early = rotate(&operator, &["--reload-pid", &pid], None).await;
    std::fs::remove_dir(&blocked).unwrap();
    assert!(!early.status.success());
    assert_eq!(
        pair(),
        fourth,
        "a single left-over copy is never put back beside the other file"
    );
    assert!(leftovers(&state).is_empty(), "{:?}", leftovers(&state));
    installed.restart().await;
    name_address(installed.address);
    let pid = installed.pid().to_string();
    connects(&installed, "reviews", None)
        .await
        .expect("after a kill during the clean-up certificate and key belong together");
    let cleaned = rotate(&operator, &["--reload-pid", &pid], None).await;
    assert!(cleaned.status.success(), "{}", said(&cleaned));
    assert!(installed.reloaded().await.contains("changed=true"));
    let fifth = pair();
    assert!(
        fifth.0 != fourth.0 && fifth.1 != fourth.1,
        "a new pair, nothing put back"
    );
    assert!(leftovers(&state).is_empty(), "{:?}", leftovers(&state));
    connects(&installed, "agent", None)
        .await
        .expect("fifth pair");

    // Two kills in a row: the first after both switches, the second while
    // the next run is putting the old pair back (certificate done, key not
    // yet). What is left says how to finish, and the pair that was in place
    // before the first kill comes back whole.
    let first_kill = rotate(&operator, &["--reload-pid", &pid], Some("after-switches")).await;
    assert!(!first_kill.status.success());
    assert!(
        pair().0 != fifth.0 && pair().1 != fifth.1,
        "both were switched"
    );
    let second_kill = rotate(
        &operator,
        &["--reload-pid", &pid],
        Some("while-putting-back"),
    )
    .await;
    assert!(!second_kill.status.success());
    assert_eq!(
        leftovers(&state),
        [format!(
            "{}.previous",
            key.file_name().unwrap().to_str().unwrap()
        )],
        "only the key's copy is left"
    );
    assert_eq!(pair().0, fifth.0, "the certificate was put back");
    assert_ne!(pair().1, fifth.1, "the key was not yet");
    std::fs::create_dir(&blocked).unwrap();
    let finishing = rotate(&operator, &["--reload-pid", &pid], None).await;
    std::fs::remove_dir(&blocked).unwrap();
    assert!(!finishing.status.success());
    assert_eq!(
        pair(),
        fifth,
        "the next run finished putting the old pair back"
    );
    assert!(leftovers(&state).is_empty(), "{:?}", leftovers(&state));
    connects(&installed, "agent", None)
        .await
        .expect("the server and its client files agree again");

    // Killed between the switches again, and this time the server is
    // started in that state: it refuses and names the command to run.
    let killed = rotate(&operator, &["--reload-pid", &pid], Some("between-switches")).await;
    assert!(!killed.status.success());
    installed.stop().await;
    let refused = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args(["serve", "--config"])
        .arg(&server)
        .output()
        .await
        .unwrap();
    assert!(
        !refused.status.success() && said(&refused).contains("connect rotate-tls"),
        "a start with a key and certificate that do not belong together is refused by name: {}",
        said(&refused)
    );
    // On a stopped server the command needs no process. It undoes the
    // half-done switch, rotates, and the server starts with the pair.
    let stale = rotate(&operator, &["--reload-pid", &pid], None).await;
    assert!(!stale.status.success(), "no server runs: {}", said(&stale));
    let again = rotate(&operator, &[], None).await;
    assert!(again.status.success(), "{}", said(&again));
    assert!(leftovers(&state).is_empty(), "{:?}", leftovers(&state));
    let sixth = pair();
    assert!(sixth.0 != fifth.0 && sixth.1 != fifth.1);
    installed.serve().await;
    connects(&installed, "agent", None)
        .await
        .expect("the sixth pair serves after a start");
    let fifth_trust = keep("fifth-certificate.der", &fifth.0);
    assert!(connects(&installed, "agent", Some(&fifth_trust))
        .await
        .is_err());
    installed.stop().await;
}

fn beside_name(path: &std::path::Path) -> std::path::PathBuf {
    let mut name = path.file_name().unwrap().to_os_string();
    name.push(".rotating");
    path.with_file_name(name)
}
