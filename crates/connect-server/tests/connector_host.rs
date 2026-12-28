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
    let shipped = connect(&["serve".as_ref(), "--config".as_ref(), server_file.as_os_str()]);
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
    let health = connect(&["health".as_ref(), "--config".as_ref(), operator_file.as_os_str()]);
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
    installation.say("host-second", "Is violet still approved?").await;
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

/// The template with its first send held for good, so that a second message
/// stays in the queue behind it.
struct HoldsFirst {
    provider: std::sync::Arc<LocalProvider>,
    held: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
}
impl HoldsFirst {
    async fn hold_the_first(&self) {
        if !self.held.swap(true, std::sync::atomic::Ordering::SeqCst) {
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
    }
}
#[async_trait::async_trait]
impl connect_connector_api::Connector for HoldsFirst {
    fn name(&self) -> &'static str {
        connect_connector_api::Connector::name(self.provider.as_ref())
    }
    fn descriptor(&self) -> connect_connector_api::Descriptor {
        connect_connector_api::Connector::descriptor(self.provider.as_ref())
    }
    fn manifest(&self) -> connect_connector_api::manifest::Manifest {
        connect_connector_api::Connector::manifest(self.provider.as_ref())
    }
    fn configuration(&self) -> std::collections::BTreeMap<String, String> {
        connect_connector_api::Connector::configuration(self.provider.as_ref())
    }
    fn message_extension(&self) -> Option<&dyn connect_connector_api::lifecycle::MessageExtension> {
        Some(self)
    }
    async fn deliver(
        &self,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::Completion, connect_connector_api::Failure> {
        self.hold_the_first().await;
        connect_connector_api::Connector::deliver(self.provider.as_ref(), request, permit).await
    }
    async fn deliver_observed(
        &self,
        id: &str,
        request: &connect_connector_api::DeliveryRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        self.hold_the_first().await;
        connect_connector_api::Connector::deliver_observed(
            self.provider.as_ref(),
            id,
            request,
            permit,
        )
        .await
    }
}
#[async_trait::async_trait]
impl connect_connector_api::lifecycle::MessageExtension for HoldsFirst {
    async fn message_status(
        &self,
        id: &str,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        connect_connector_api::Connector::message_extension(self.provider.as_ref())
            .unwrap()
            .message_status(id, permit)
            .await
    }
    async fn send(
        &self,
        request: &connect_connector_api::lifecycle::MessageRequest,
        permit: connect_connector_api::DispatchPermit,
    ) -> Result<connect_connector_api::lifecycle::MessageReceipt, connect_connector_api::Failure>
    {
        self.hold_the_first().await;
        connect_connector_api::Connector::message_extension(self.provider.as_ref())
            .unwrap()
            .send(request, permit)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_copy_served_by_the_host_never_sends_what_the_original_had_queued() {
    let wait = std::time::Duration::from_secs(20);
    let installation = Installation::new(CONNECTOR).await;
    // A message is still in the queue when the original stops: the send
    // before it never returns.
    let held = std::sync::Arc::new(HoldsFirst {
        provider: std::sync::Arc::new(ledger(&installation)),
        held: Default::default(),
        entered: tokio::sync::Notify::new(),
    });
    let server = installation.start(vec![held.clone()]).await.unwrap();
    installation.say("held", "held-at-backup").await;
    tokio::time::timeout(wait, held.entered.notified())
        .await
        .expect("the first send began");
    let first = installation.deliveries(CONNECTOR).await;
    assert_eq!(first.len(), 1, "{first:?}");
    let first = first[0].0.clone();
    installation.say("queued", "queued-at-backup").await;
    let queued = installation
        .delivery_where(CONNECTOR, |job, _| job != first)
        .await;
    tokio::time::timeout(wait, server.shutdown())
        .await
        .expect("the server stops with a send in flight")
        .unwrap();
    drop(held);
    assert_eq!(ledger(&installation).effects(&queued), 0);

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

    // The copy, served by the host program with the same connector: it sends
    // its own new message and never the one the original had queued.
    let host = Program::host(&copy, &installation.fixture).await.unwrap();
    installation.say("copy-own", "said-in-the-copy").await;
    installation
        .wait_for_body(&["Current request: said-in-the-copy"])
        .await;
    let states = installation.deliveries(CONNECTOR).await;
    eprintln!("copy states: {states:?}");
    assert!(
        states
            .iter()
            .any(|(job, state)| *job == queued && state == "uncertain"),
        "{states:?}"
    );
    host.stop().await;
    assert_eq!(
        ledger(&installation).effects(&queued),
        0,
        "the copy sent what the original had queued"
    );

    // Control: the original, started again by the same program, sends it.
    let host = Program::host(&installation.state, &installation.fixture)
        .await
        .unwrap();
    installation
        .wait_for_body(&["Current request: queued-at-backup"])
        .await;
    host.stop().await;
    assert_eq!(ledger(&installation).effects(&queued), 1);
}
