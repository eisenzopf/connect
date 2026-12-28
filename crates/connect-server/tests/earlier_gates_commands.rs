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
