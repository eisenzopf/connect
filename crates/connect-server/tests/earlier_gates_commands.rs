#![recursion_limit = "256"]
//! Commands of the 0.1 server on today's installed program: each one that no
//! longer runs says so by name and names what does the same thing today, and
//! what it names exists.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use connect_server::cli::retired::{CONNECTED_APP, RETIRED};

#[path = "support/installed_program.rs"]
mod installed_program;
use installed_program::connect;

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
