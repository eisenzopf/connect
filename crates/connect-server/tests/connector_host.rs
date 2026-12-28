#![recursion_limit = "256"]
//! A contributor's connector in a server program of its own.
//!
//! The installation is made by the installed `connect init`. The server is
//! the built host example (`examples/connector_host.rs`), which carries the
//! template connector and calls the function `connect serve` calls. Build
//! both before this program:
//!
//! ```sh
//! cargo build -p connect-server --example connector_host
//! cargo test -p connect-server --test connector_host
//! ```
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#[path = "support/contributed_host.rs"]
mod support;
use connect_client::MessageDraft;
use connect_connector_api::conformance::Fixture;
use connect_connector_template::LocalProvider;
use connect_protocol::messages::MessageAudience;
use std::ffi::OsStr;
use support::{connect, Installation, Program};

const CONNECTOR: &str = "local-contributor";

fn ledger(installation: &Installation) -> LocalProvider {
    LocalProvider::open_fixture(installation.fixture.clone()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_program_runs_the_template_on_an_installation_and_keeps_one_effect_after_a_restart()
{
    let installation = Installation::new(CONNECTOR).await;
    let server_file = installation.state.join("server.toml");
    let operator_file = installation.state.join("operator.application.toml");

    // The shipped program has no such connector compiled in and says so.
    let shipped = connect(&[
        "serve".as_ref(),
        "--config".as_ref(),
        server_file.as_os_str(),
    ]);
    assert!(!shipped.status.success(), "connect serve started");
    assert!(
        String::from_utf8_lossy(&shipped.stderr)
            .contains("Contributed message accounts require an explicit trusted driver"),
        "connect serve: {}",
        String::from_utf8_lossy(&shipped.stderr)
    );

    let host = Program::host(&installation.state, &installation.fixture)
        .await
        .unwrap();
    let draft = MessageDraft::text(MessageAudience::all(), "The approved color is violet.");
    let mut client = installation.client().await;
    let receipt = client
        .send_message(
            "host-first",
            &installation.conversation,
            "host-first-message",
            draft.clone(),
        )
        .await
        .unwrap();
    let job = installation.delivery(CONNECTOR, "delivered").await;
    let answered = |bodies: &[String]| {
        bodies
            .iter()
            .filter(|b| b.ends_with("Current request: The approved color is violet."))
            .count()
    };
    assert_eq!(
        answered(&installation.bodies().await),
        1,
        "the connector's reply is in the conversation once"
    );

    // The operator's commands work on an installation that a host serves.
    let health = connect(&[
        "health".as_ref(),
        "--config".as_ref(),
        operator_file.as_os_str(),
    ]);
    assert!(
        health.status.success(),
        "connect health: {}",
        String::from_utf8_lossy(&health.stderr)
    );
    let backup = installation.temp.path().join("backup");
    let operator_key = installation.state.join("operator.toml");
    let arguments: [&OsStr; 7] = [
        "backup".as_ref(),
        "--config".as_ref(),
        operator_key.as_os_str(),
        "--server-config".as_ref(),
        server_file.as_os_str(),
        "--output".as_ref(),
        backup.as_os_str(),
    ];
    let running = connect(&arguments);
    assert!(!running.status.success(), "backup beside a serving host");
    assert!(
        String::from_utf8_lossy(&running.stderr).contains("Stop the server before backup"),
        "connect backup: {}",
        String::from_utf8_lossy(&running.stderr)
    );
    drop(client);
    host.stop().await;
    assert_eq!(ledger(&installation).effects(&job), 1);
    let stopped = connect(&arguments);
    assert!(
        stopped.status.success(),
        "connect backup: {}",
        String::from_utf8_lossy(&stopped.stderr)
    );

    // A new process on the same files: the same request has the same answer
    // and the provider is not called again.
    let host = Program::host(&installation.state, &installation.fixture)
        .await
        .unwrap();
    let mut client = installation.client().await;
    assert_eq!(
        client
            .send_message(
                "host-first",
                &installation.conversation,
                "host-first-message",
                draft,
            )
            .await
            .unwrap(),
        receipt
    );
    installation
        .say("host-second", "Is violet still approved?")
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let bodies = installation.bodies().await;
            if bodies
                .iter()
                .any(|b| b.contains("Current request: Is violet still approved?"))
            {
                assert_eq!(answered(&bodies), 1, "{bodies:#?}");
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the restarted host answers a new message");
    drop(client);
    host.stop().await;
    assert_eq!(ledger(&installation).effects(&job), 1);
}

/// The operator's request for one status pass over unknown sends.
fn ask_for_a_status_pass(host: &Program) {
    rustix::process::kill_process(host.pid(), rustix::process::Signal::USR1).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_copy_served_by_the_host_leaves_the_originals_unknown_send_alone() {
    use connect_connector_api::conformance::Injection;
    let installation = Installation::new(CONNECTOR).await;
    // The original sends a message whose answer is lost: the provider has it
    // once, and the installation does not know the outcome.
    let provider = std::sync::Arc::new(ledger(&installation));
    provider.inject(Injection::UncertainMessage);
    let server = installation.start(vec![provider.clone()]).await.unwrap();
    installation.say("unknown", "unknown-at-backup").await;
    let job = installation.delivery(CONNECTOR, "uncertain").await;
    server.shutdown().await.unwrap();
    drop(provider);
    assert_eq!(ledger(&installation).effects(&job), 1);

    let backup = installation.temp.path().join("backup");
    let copy = installation.temp.path().join("copy");
    let server_file = installation.state.join("server.toml");
    let operator_key = installation.state.join("operator.toml");
    let done = connect(&[
        "backup".as_ref(),
        "--config".as_ref(),
        operator_key.as_os_str(),
        "--server-config".as_ref(),
        server_file.as_os_str(),
        "--output".as_ref(),
        backup.as_os_str(),
    ]);
    assert!(
        done.status.success(),
        "connect backup: {}",
        String::from_utf8_lossy(&done.stderr)
    );
    let done = connect(&[
        "restore".as_ref(),
        "--backup".as_ref(),
        backup.as_os_str(),
        "--directory".as_ref(),
        copy.as_os_str(),
    ]);
    assert!(
        done.status.success(),
        "connect restore: {}",
        String::from_utf8_lossy(&done.stderr)
    );

    // The copy, served by the host program with the same connector and the
    // same provider: asked for a status pass, it does not ask the provider
    // about the original's send, which stays unknown and is not sent again.
    let host = Program::host(&copy, &installation.fixture).await.unwrap();
    ask_for_a_status_pass(&host);
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    assert_eq!(
        installation.deliveries(CONNECTOR).await,
        [(job.clone(), "uncertain".to_owned())]
    );
    host.stop().await;
    assert_eq!(ledger(&installation).effects(&job), 1);

    // Control: the original, served by the same program and asked the same
    // way, reads the outcome from the provider and settles its send.
    let host = Program::host(&installation.state, &installation.fixture)
        .await
        .unwrap();
    assert_eq!(installation.delivery(CONNECTOR, "uncertain").await, job);
    ask_for_a_status_pass(&host);
    assert_eq!(installation.delivery(CONNECTOR, "delivered").await, job);
    host.stop().await;
    assert_eq!(ledger(&installation).effects(&job), 1);
}
